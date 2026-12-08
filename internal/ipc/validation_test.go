package ipc

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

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
