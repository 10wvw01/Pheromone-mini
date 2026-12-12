package ipc

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
)

const ProtocolVersion uint16 = 1

type ProtocolKind string

const (
	NodeProtocol  ProtocolKind = "node"
	QueueProtocol ProtocolKind = "queue"
)

var (
	ErrProtocolMismatch = errors.New("ipc: request does not match connection protocol")
	ErrInvalidEnvelope  = errors.New("ipc: invalid request envelope")
)

type NodeRequestEnvelope struct {
	ProtocolVersion  uint16          `json:"protocol_version"`
	ClientInstanceID string          `json:"client_instance_id"`
	RequestSequence  uint64          `json:"request_sequence"`
	RequestID        string          `json:"request_id"`
	MessageType      string          `json:"message_type"`
	Payload          json.RawMessage `json:"payload"`
}

type QueueRequestEnvelope struct {
	ProtocolVersion              uint16          `json:"protocol_version"`
	ClientInstanceID             string          `json:"client_instance_id"`
	RequestSequence              uint64          `json:"request_sequence"`
	RequestCreatedMonotonicRawNS uint64          `json:"request_created_monotonic_raw_ns"`
	RequestID                    string          `json:"request_id"`
	MessageType                  string          `json:"message_type"`
	Payload                      json.RawMessage `json:"payload"`
}

type ResponseEnvelope struct {
	ProtocolVersion uint16          `json:"protocol_version"`
	RequestID       string          `json:"request_id"`
	MessageType     string          `json:"message_type"`
	Success         bool            `json:"success"`
	ErrorCode       string          `json:"error_code"`
	ErrorMessage    string          `json:"error_message"`
	Payload         json.RawMessage `json:"payload"`
}

type EventEnvelope struct {
	ProtocolVersion uint16          `json:"protocol_version"`
	EventID         string          `json:"event_id,omitempty"`
	EventSequence   uint64          `json:"event_sequence,omitempty"`
	MessageType     string          `json:"message_type"`
	QueueID         string          `json:"queue_id,omitempty"`
	QueueGeneration uint64          `json:"queue_generation,omitempty"`
	Payload         json.RawMessage `json:"payload,omitempty"`
}

// RequestIdentity belongs to exactly one Node or Queue IPC client and is
// retained across reconnects. Reusing an envelope preserves its RequestID
// and payload when the caller must replay an unknown result.
type RequestIdentity struct {
	protocol         ProtocolKind
	clientInstanceID string
	sequence         atomic.Uint64
}

// NewRequestIdentity 创建客户端请求身份和编号器。
// 参数：protocol 为ProtocolKind 值。
// 返回：指向 RequestIdentity 的引用；操作失败原因，成功时为 nil。
func NewRequestIdentity(protocol ProtocolKind) (*RequestIdentity, error) {
	if protocol != NodeProtocol && protocol != QueueProtocol {
		return nil, ErrProtocolMismatch
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("ipc: create client instance ID: %w", err)
	}
	raw[6] = (raw[6] & 0x0f) | 0x40
	raw[8] = (raw[8] & 0x3f) | 0x80
	id := hex.EncodeToString(raw[:])
	return &RequestIdentity{protocol: protocol, clientInstanceID: id[:8] + "-" + id[8:12] + "-" + id[12:16] + "-" + id[16:20] + "-" + id[20:]}, nil
}

// ClientInstanceID 取得客户端实例标识。
// 返回：该请求编号器使用的客户端实例标识。
func (i *RequestIdentity) ClientInstanceID() string {
	if i == nil {
		return ""
	}
	return i.clientInstanceID
}

// NewNodeRequest 创建 Node 请求信封。
// 参数：messageType 为协议消息类型；payload 为协议或槽位中的业务载荷。
// 返回：带新标识的 Node 请求信封及负载编码错误。
func (i *RequestIdentity) NewNodeRequest(messageType string, payload any) (NodeRequestEnvelope, error) {
	if i == nil || i.clientInstanceID == "" {
		return NodeRequestEnvelope{}, fmt.Errorf("%w: missing request identity", ErrInvalidEnvelope)
	}
	if i.protocol != NodeProtocol {
		return NodeRequestEnvelope{}, ErrProtocolMismatch
	}
	body, err := marshalPayload(payload)
	if err != nil {
		return NodeRequestEnvelope{}, err
	}
	if !validRequestType(NodeProtocol, messageType) || !objectPayload(body) {
		return NodeRequestEnvelope{}, ErrInvalidEnvelope
	}
	sequence := i.sequence.Add(1)
	return NodeRequestEnvelope{
		ProtocolVersion: ProtocolVersion, ClientInstanceID: i.clientInstanceID,
		RequestSequence: sequence, RequestID: fmt.Sprintf("%s:%d", i.clientInstanceID, sequence),
		MessageType: messageType, Payload: body,
	}, nil
}

// NewQueueRequest 创建 Queue 请求信封。
// 参数：messageType 为协议消息类型；payload 为协议或槽位中的业务载荷。
// 返回：含客户端标识、序号和创建时刻的 Queue 请求信封及构造错误。
func (i *RequestIdentity) NewQueueRequest(messageType string, payload any) (QueueRequestEnvelope, error) {
	if i == nil || i.clientInstanceID == "" {
		return QueueRequestEnvelope{}, fmt.Errorf("%w: missing request identity", ErrInvalidEnvelope)
	}
	if i.protocol != QueueProtocol {
		return QueueRequestEnvelope{}, ErrProtocolMismatch
	}
	body, err := marshalPayload(payload)
	if err != nil {
		return QueueRequestEnvelope{}, err
	}
	return i.NewQueueRequestEncoded(messageType, body)
}

// NewQueueRequestEncoded builds an envelope around an already encoded JSON
// object. The caller keeps the payload immutable while the request is pending.
func (i *RequestIdentity) NewQueueRequestEncoded(messageType string, body json.RawMessage) (QueueRequestEnvelope, error) {
	if i == nil || i.clientInstanceID == "" {
		return QueueRequestEnvelope{}, fmt.Errorf("%w: missing request identity", ErrInvalidEnvelope)
	}
	if i.protocol != QueueProtocol {
		return QueueRequestEnvelope{}, ErrProtocolMismatch
	}
	if !validRequestType(QueueProtocol, messageType) || !objectPayload(body) {
		return QueueRequestEnvelope{}, ErrInvalidEnvelope
	}
	createdAt, err := MonotonicRawNowNS()
	if err != nil {
		return QueueRequestEnvelope{}, fmt.Errorf("ipc: read CLOCK_MONOTONIC_RAW: %w", err)
	}
	sequence := i.sequence.Add(1)
	return QueueRequestEnvelope{
		ProtocolVersion: ProtocolVersion, ClientInstanceID: i.clientInstanceID,
		RequestSequence: sequence, RequestCreatedMonotonicRawNS: createdAt,
		RequestID:   fmt.Sprintf("%s:%d", i.clientInstanceID, sequence),
		MessageType: messageType, Payload: body,
	}, nil
}

// ValidateNodeRequest 验证 Node 请求的信封约束。
// 参数：req 为本次调用的请求。
// 返回：操作失败原因，成功时为 nil。
func ValidateNodeRequest(req NodeRequestEnvelope) error {
	if req.ProtocolVersion != ProtocolVersion || req.ClientInstanceID == "" ||
		req.RequestSequence == 0 || req.RequestID != fmt.Sprintf("%s:%d", req.ClientInstanceID, req.RequestSequence) ||
		!validRequestType(NodeProtocol, req.MessageType) || !objectPayload(req.Payload) {
		return ErrInvalidEnvelope
	}
	return nil
}

// ValidateQueueRequest 验证 Queue 请求的信封约束。
// 参数：req 为本次调用的请求。
// 返回：操作失败原因，成功时为 nil。
func ValidateQueueRequest(req QueueRequestEnvelope) error {
	if req.ProtocolVersion != ProtocolVersion || req.ClientInstanceID == "" ||
		req.RequestSequence == 0 || req.RequestCreatedMonotonicRawNS == 0 ||
		req.RequestID != fmt.Sprintf("%s:%d", req.ClientInstanceID, req.RequestSequence) ||
		!validRequestType(QueueProtocol, req.MessageType) || !objectPayload(req.Payload) {
		return ErrInvalidEnvelope
	}
	return nil
}

// marshalPayload 将业务负载编码为 JSON。
// 参数：payload 为协议或槽位中的业务载荷。
// 返回：原始 JSON 数据；操作失败原因，成功时为 nil。
func marshalPayload(payload any) (json.RawMessage, error) {
	if payload == nil {
		return json.RawMessage("{}"), nil
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("ipc: marshal payload: %w", err)
	}
	return body, nil
}
