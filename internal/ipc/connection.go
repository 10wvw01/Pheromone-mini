package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"triggerEngine/internal/perftrace"
)

var (
	ErrConnectionClosed = errors.New("ipc: connection closed")
	ErrRequestInFlight  = errors.New("ipc: request ID is already in flight")
	ErrEventBufferFull  = errors.New("ipc: event buffer full; reconnect and resubscribe")
)

type callResult struct {
	response ResponseEnvelope
	err      error
}

type Conn struct {
	conn     net.Conn
	protocol ProtocolKind
	maxFrame uint32

	writeGate chan struct{}
	mu        sync.Mutex
	pending   map[string]chan callResult
	err       error

	events chan EventEnvelope
	done   chan struct{}
	once   sync.Once
}

func NewConn(conn net.Conn, protocol ProtocolKind, maxFrameBytes uint32) (*Conn, error) {
	if conn == nil || (protocol != NodeProtocol && protocol != QueueProtocol) {
		return nil, fmt.Errorf("ipc: invalid connection or protocol %q", protocol)
	}
	c := &Conn{
		conn: conn, protocol: protocol, maxFrame: normalizeMaxFrameBytes(maxFrameBytes),
		pending: make(map[string]chan callResult), events: make(chan EventEnvelope, 128),
		done: make(chan struct{}), writeGate: make(chan struct{}, 1),
	}
	go c.readLoop()
	return c, nil
}

func (c *Conn) Protocol() ProtocolKind       { return c.protocol }
func (c *Conn) Events() <-chan EventEnvelope { return c.events }
func (c *Conn) Done() <-chan struct{}        { return c.done }

func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *Conn) CallNode(ctx context.Context, req NodeRequestEnvelope, result any) error {
	if c.protocol != NodeProtocol {
		return ErrProtocolMismatch
	}
	if err := ValidateNodeRequest(req); err != nil {
		return err
	}
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("ipc: marshal Node request: %w", err)
	}
	return c.call(ctx, req.RequestID, body, result)
}

func (c *Conn) CallQueue(ctx context.Context, req QueueRequestEnvelope, result any) error {
	if c.protocol != QueueProtocol {
		return ErrProtocolMismatch
	}
	if err := ValidateQueueRequest(req); err != nil {
		return err
	}
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("ipc: marshal Queue request: %w", err)
	}
	return c.call(ctx, req.RequestID, body, result)
}

func (c *Conn) call(ctx context.Context, requestID string, body []byte, result any) error {
	if ctx == nil {
		return errors.New("ipc: nil call context")
	}
	if uint64(len(body)) > uint64(c.maxFrame) {
		return fmt.Errorf("%w: got %d bytes, maximum %d", ErrFrameTooBig, len(body), c.maxFrame)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ch := make(chan callResult, 1)
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return err
	}
	if _, exists := c.pending[requestID]; exists {
		c.mu.Unlock()
		return ErrRequestInFlight
	}
	c.pending[requestID] = ch
	c.mu.Unlock()
	defer c.removePending(requestID, ch)

	select {
	case c.writeGate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.Err()
	}
	if err := ctx.Err(); err != nil {
		<-c.writeGate
		return err
	}
	// A cancelled partial write cannot safely share the stream with later frames.
	stopWrite := context.AfterFunc(ctx, func() { _ = c.conn.Close() })
	perftrace.Detail("rpc.client_send", perftrace.Record{Request: requestID})
	err := WriteFrame(c.conn, body, c.maxFrame)
	stopWrite()
	<-c.writeGate
	if err != nil {
		c.fail(err)
		return fmt.Errorf("ipc: send request %s: %w", requestID, err)
	}

	select {
	case got := <-ch:
		perftrace.Detail("rpc.client_decode_start", perftrace.Record{Request: requestID})
		if got.err != nil {
			return got.err
		}
		if !got.response.Success {
			return &RemoteError{Code: got.response.ErrorCode, Message: got.response.ErrorMessage}
		}
		if result == nil || len(got.response.Payload) == 0 || string(got.response.Payload) == "null" {
			return nil
		}
		if err := json.Unmarshal(got.response.Payload, result); err != nil {
			return fmt.Errorf("ipc: decode response %s: %w", requestID, err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		if err := c.Err(); err != nil {
			return err
		}
		return ErrConnectionClosed
	}
}

func (c *Conn) removePending(requestID string, call chan callResult) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// The reader can complete this call before the caller observes cancellation.
	// Cleanup must leave a newer replay of the same RequestID in place.
	if c.pending[requestID] == call {
		delete(c.pending, requestID)
	}
}

func (c *Conn) readLoop() {
	for {
		body, err := ReadFrame(c.conn, c.maxFrame)
		if err != nil {
			c.fail(err)
			return
		}
		var header struct {
			ProtocolVersion uint16 `json:"protocol_version"`
			MessageType     string `json:"message_type"`
		}
		if err := json.Unmarshal(body, &header); err != nil {
			c.fail(fmt.Errorf("ipc: decode message header: %w", err))
			return
		}
		if header.ProtocolVersion != ProtocolVersion {
			c.fail(fmt.Errorf("ipc: unsupported protocol version %d", header.ProtocolVersion))
			return
		}
		if header.MessageType == "RESPONSE" {
			var response ResponseEnvelope
			if err := decodeEnvelope(body, &response, "protocol_version", "request_id", "message_type", "success", "error_code", "error_message", "payload"); err != nil || response.RequestID == "" || (response.Success && response.ErrorCode != "") || (!response.Success && response.ErrorCode == "") {
				c.fail(fmt.Errorf("ipc: malformed response envelope"))
				return
			}
			c.mu.Lock()
			ch := c.pending[response.RequestID]
			if ch != nil {
				delete(c.pending, response.RequestID)
			}
			c.mu.Unlock()
			perftrace.Detail("rpc.client_response", perftrace.Record{Request: response.RequestID, Result: response.ErrorCode})
			if ch != nil {
				ch <- callResult{response: response}
			}
			continue
		}
		var event EventEnvelope
		fields := []string{"protocol_version", "event_id", "event_sequence", "message_type", "payload"}
		if c.protocol == QueueProtocol {
			fields = append(fields, "queue_id", "queue_generation")
		}
		if err := decodeEnvelope(body, &event, fields...); err != nil || !validEventType(c.protocol, event.MessageType) || event.EventID == "" || event.EventSequence == 0 || !objectPayload(event.Payload) {
			c.fail(fmt.Errorf("ipc: malformed event envelope"))
			return
		}
		if event.MessageType == "READABLE" {
			perftrace.Detail("rpc.readable_received", perftrace.Record{Event: event.EventID, Sequence: event.EventSequence,
				Queue: event.QueueID, Generation: event.QueueGeneration})
		}
		select {
		case c.events <- event:
		default:
			c.fail(ErrEventBufferFull)
			return
		}
	}
}

func (c *Conn) fail(err error) {
	c.once.Do(func() {
		c.mu.Lock()
		c.err = err
		pending := c.pending
		c.pending = make(map[string]chan callResult)
		c.mu.Unlock()
		close(c.done)
		_ = c.conn.Close()
		for _, ch := range pending {
			ch <- callResult{err: err}
		}
	})
}

func (c *Conn) Close() error {
	c.fail(ErrConnectionClosed)
	return nil
}
