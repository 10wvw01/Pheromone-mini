package ipc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"unicode/utf8"
)

// decodeEnvelope validates exact top-level field names and rejects duplicate
// keys. Unlike json.Unmarshal, it cannot silently accept another protocol's
// envelope or replace invalid UTF-8. Payload DTO validation belongs to handlers.
func decodeEnvelope(body []byte, dst any, fields ...string) error {
	if !utf8.Valid(body) {
		return fmt.Errorf("%w: invalid UTF-8", ErrInvalidEnvelope)
	}
	allowed := make(map[string]bool, len(fields))
	for _, field := range fields {
		allowed[field] = true
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	token, err := dec.Token()
	if err != nil || token != json.Delim('{') {
		return fmt.Errorf("%w: expected JSON object", ErrInvalidEnvelope)
	}
	seen := make(map[string]bool, len(fields))
	for dec.More() {
		token, err := dec.Token()
		name, ok := token.(string)
		if err != nil || !ok || !allowed[name] || seen[name] {
			return fmt.Errorf("%w: unknown or repeated field %q", ErrInvalidEnvelope, name)
		}
		seen[name] = true
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidEnvelope, err)
		}
	}
	if token, err := dec.Token(); err != nil || token != json.Delim('}') {
		return ErrInvalidEnvelope
	}
	if _, err := dec.Token(); err != io.EOF {
		return ErrInvalidEnvelope
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEnvelope, err)
	}
	return nil
}

func objectPayload(raw json.RawMessage) bool {
	b := bytes.TrimSpace(raw)
	return len(b) > 0 && b[0] == '{' && utf8.Valid(b) && json.Valid(b)
}

func validRequestType(protocol ProtocolKind, name string) bool {
	switch protocol {
	case NodeProtocol:
		switch name {
		case "REGISTER_PROCESS", "PROCESS_LOAD_REPORT", "UNREGISTER_PROCESS":
			return true
		}
	case QueueProtocol:
		switch name {
		case "CREATE_TASK_OUTPUT", "RETIRE_TASK_OUTPUT", "LIST_TASK_OUTPUTS", "TRY_WRITE", "RECEIVE",
			"RENEW_LEASE", "ACK", "REJECT", "TRANSFER", "SUBSCRIBE", "UNSUBSCRIBE",
			"SUBSCRIBE_REGISTRY_EVENTS", "UNSUBSCRIBE_REGISTRY_EVENTS":
			return true
		}
	}
	return false
}

func validEventType(protocol ProtocolKind, name string) bool {
	switch protocol {
	case NodeProtocol:
		return name == "PROCESS_STATE_CHANGED"
	case QueueProtocol:
		switch name {
		case "READABLE", "WRITABLE", "SUBSCRIBED", "UNSUBSCRIBED", "QUEUE_RETIRED",
			"JOURNAL_WRITABLE", "REQUEST_LEDGER_WRITABLE", "QUEUE_STATE_CHANGED":
			return true
		}
	}
	return false
}
