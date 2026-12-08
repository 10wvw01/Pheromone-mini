package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
)

type IncomingRequest struct {
	Protocol                     ProtocolKind
	ClientInstanceID             string
	RequestSequence              uint64
	RequestCreatedMonotonicRawNS uint64
	RequestID                    string
	MessageType                  string
	Payload                      json.RawMessage
}

type Handler func(context.Context, *Peer, IncomingRequest) (any, error)

type Peer struct {
	conn     net.Conn
	protocol ProtocolKind
	maxFrame uint32
	writeMu  *sync.Mutex
}

func (p *Peer) Protocol() ProtocolKind { return p.protocol }

func (p *Peer) SendEvent(event EventEnvelope) error {
	if p == nil || p.conn == nil {
		return ErrConnectionClosed
	}
	if event.ProtocolVersion == 0 {
		event.ProtocolVersion = ProtocolVersion
	}
	if event.ProtocolVersion != ProtocolVersion || !validEventType(p.protocol, event.MessageType) || event.EventID == "" || event.EventSequence == 0 || !objectPayload(event.Payload) {
		return fmt.Errorf("%w: invalid event envelope", ErrInvalidEnvelope)
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("ipc: marshal event: %w", err)
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if err := WriteFrame(p.conn, body, p.maxFrame); err != nil {
		return fmt.Errorf("ipc: send event: %w", err)
	}
	return nil
}

type RPCError struct {
	Code    string
	Message string
}

func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	return e.Code + ": " + e.Message
}

// ServeConn serves one full-duplex IPC connection. Requests may execute
// concurrently; response frames are serialized and matched by RequestID.
func ServeConn(ctx context.Context, conn net.Conn, protocol ProtocolKind, maxFrameBytes uint32, handler Handler) error {
	if ctx == nil || conn == nil || handler == nil || (protocol != NodeProtocol && protocol != QueueProtocol) {
		return errors.New("ipc: invalid ServeConn arguments")
	}
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopClose := context.AfterFunc(serveCtx, func() { _ = conn.Close() })
	defer stopClose()

	var wg sync.WaitGroup
	writeMu := &sync.Mutex{}
	peer := &Peer{conn: conn, protocol: protocol, maxFrame: normalizeMaxFrameBytes(maxFrameBytes), writeMu: writeMu}

	var serveErr error
	for {
		body, err := ReadFrame(conn, peer.maxFrame)
		if err != nil {
			serveErr = err
			break
		}
		request, err := decodeRequest(protocol, body)
		if err != nil {
			serveErr = err
			break
		}
		wg.Add(1)
		go func(req IncomingRequest) {
			defer wg.Done()
			payload, callErr := handler(serveCtx, peer, req)
			response := ResponseEnvelope{
				ProtocolVersion: ProtocolVersion,
				RequestID:       req.RequestID,
				MessageType:     "RESPONSE",
				Success:         callErr == nil,
			}
			if callErr != nil {
				var rpcErr *RPCError
				if errors.As(callErr, &rpcErr) {
					response.ErrorCode, response.ErrorMessage = rpcErr.Code, rpcErr.Message
				} else {
					response.ErrorCode, response.ErrorMessage = "INTERNAL_ERROR", callErr.Error()
				}
			} else {
				response.Payload, callErr = marshalPayload(payload)
				if callErr != nil {
					response.Success = false
					response.ErrorCode = "INTERNAL_ERROR"
					response.ErrorMessage = callErr.Error()
				}
			}
			frame, marshalErr := json.Marshal(response)
			if marshalErr != nil {
				_ = conn.Close()
				return
			}
			writeMu.Lock()
			writeErr := WriteFrame(conn, frame, peer.maxFrame)
			writeMu.Unlock()
			if writeErr != nil {
				_ = conn.Close()
			}
		}(request)
	}

	cancel()
	_ = conn.Close()
	wg.Wait()
	if ctx.Err() != nil {
		return nil
	}
	if errors.Is(serveErr, io.EOF) || errors.Is(serveErr, net.ErrClosed) {
		return nil
	}
	return serveErr
}

func decodeRequest(protocol ProtocolKind, body []byte) (IncomingRequest, error) {
	switch protocol {
	case NodeProtocol:
		var req NodeRequestEnvelope
		if err := decodeEnvelope(body, &req, "protocol_version", "client_instance_id", "request_sequence", "request_id", "message_type", "payload"); err != nil {
			return IncomingRequest{}, fmt.Errorf("ipc: decode Node request: %w", err)
		}
		if err := ValidateNodeRequest(req); err != nil {
			return IncomingRequest{}, err
		}
		return IncomingRequest{
			Protocol: NodeProtocol, ClientInstanceID: req.ClientInstanceID,
			RequestSequence: req.RequestSequence, RequestID: req.RequestID,
			MessageType: req.MessageType, Payload: req.Payload,
		}, nil
	case QueueProtocol:
		var req QueueRequestEnvelope
		if err := decodeEnvelope(body, &req, "protocol_version", "client_instance_id", "request_sequence", "request_created_monotonic_raw_ns", "request_id", "message_type", "payload"); err != nil {
			return IncomingRequest{}, fmt.Errorf("ipc: decode Queue request: %w", err)
		}
		if err := ValidateQueueRequest(req); err != nil {
			return IncomingRequest{}, err
		}
		return IncomingRequest{
			Protocol: QueueProtocol, ClientInstanceID: req.ClientInstanceID,
			RequestSequence: req.RequestSequence, RequestCreatedMonotonicRawNS: req.RequestCreatedMonotonicRawNS,
			RequestID: req.RequestID, MessageType: req.MessageType, Payload: req.Payload,
		}, nil
	default:
		return IncomingRequest{}, ErrProtocolMismatch
	}
}
