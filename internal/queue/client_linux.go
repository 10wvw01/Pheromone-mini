package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/ipc"
)

// Client owns one Queue RequestIdentity across reconnects. Call serializes
// requests by wire order and retains a request whose result is still unknown.
type Client struct {
	mu       sync.Mutex
	path     string
	maxFrame uint32
	identity *ipc.RequestIdentity
	conn     *ipc.Conn
	pending  *ipc.QueueRequestEnvelope
}

func NewClient(path string, maxFrame uint32) (*Client, error) {
	identity, err := ipc.NewRequestIdentity(ipc.QueueProtocol)
	if err != nil {
		return nil, err
	}
	return &Client{path: path, maxFrame: maxFrame, identity: identity}, nil
}

func (c *Client) Connection(ctx context.Context) (*ipc.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connect(ctx)
}

func (c *Client) connect(ctx context.Context) (*ipc.Conn, error) {
	if c.conn != nil {
		select {
		case <-c.conn.Done():
			c.conn = nil
		default:
			return c.conn, nil
		}
	}
	conn, err := ipc.DialUnix(ctx, c.path, ipc.QueueProtocol, c.maxFrame)
	if err != nil {
		return nil, queueError(CodeQueueProcessUnavailable, "%v", err)
	}
	c.conn = conn
	return conn, nil
}

func (c *Client) Call(ctx context.Context, method string, request, result any) (callErr error) {
	if perftrace.Enabled() {
		at := perftrace.Now()
		start, end, trace := callTrace(request)
		if start != "" && (start[0] == 'T' || start == "D14.call" || perftrace.Detailed()) {
			trace.Operation = method
			defer func() {
				if trace.Request == "" {
					perftrace.Save(at, start, trace)
				}
				trace.Result = "ok"
				if qerr, ok := callErr.(*Error); ok {
					trace.Result = qerr.Code
				} else if callErr != nil {
					trace.Result = "error"
				}
				if delivery, ok := result.(*Delivery); ok {
					trace.TaskID, trace.Delivery, trace.Attempt = delivery.Task.TaskID, delivery.DeliveryID, delivery.Attempt
				}
				if transfer, ok := result.(*TransferResult); ok {
					trace.Transfer, trace.TaskID = transfer.TransferID, transfer.TaskID
				}
				if start == "D14.call" || start[0] == 'T' {
					perftrace.Mark(end, trace)
				} else {
					perftrace.Detail(end, trace)
				}
			}()
			return c.callRequest(ctx, method, request, result, at, start, &trace)
		}
	}
	return c.callRequest(ctx, method, request, result, 0, "", nil)
}

func (c *Client) callRequest(ctx context.Context, method string, request, result any, at uint64, stage string, trace *perftrace.Record) error {
	payload, err := json.Marshal(request)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending != nil && (c.pending.MessageType != method || !bytes.Equal(c.pending.Payload, payload)) {
		return queueError(CodeQueueProcessUnavailable, "the prior Queue request needs replay before a new request")
	}
	conn, err := c.connect(ctx)
	if err != nil {
		return err
	}
	if c.pending == nil {
		req, err := c.identity.NewQueueRequest(method, json.RawMessage(payload))
		if err != nil {
			return err
		}
		c.pending = &req
	}
	if trace != nil {
		trace.Request = c.pending.RequestID
		perftrace.Save(at, stage, *trace)
	}
	return c.call(ctx, conn, result)
}

// Resume resolves a pending RPC before reconnect subscriptions are recreated.
// Callers that need its result should replay Call with the original payload.
func (c *Client) Resume(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending == nil {
		return nil
	}
	conn, err := c.connect(ctx)
	if err != nil {
		return err
	}
	perftrace.Detail("rpc.resume", perftrace.Record{Request: c.pending.RequestID, Operation: c.pending.MessageType})
	return c.call(ctx, conn, nil)
}

func (c *Client) call(ctx context.Context, conn *ipc.Conn, result any) error {
	requestID := c.pending.RequestID
	err := conn.CallQueue(ctx, *c.pending, result)
	var remote *ipc.RemoteError
	switch {
	case err == nil:
		c.pending = nil
		return nil
	case errors.As(err, &remote):
		if remote.Code != CodeRequestLedgerFull {
			c.pending = nil
		}
		return &Error{Code: remote.Code, Message: remote.Message, RequestID: requestID}
	case errors.Is(err, ipc.ErrFrameTooBig) || errors.Is(err, ipc.ErrInvalidEnvelope):
		c.pending = nil
		// The server never admitted this sequence. A fresh identity avoids
		// leaving an unfillable gap in its old sequence watermark.
		identity, identityErr := ipc.NewRequestIdentity(ipc.QueueProtocol)
		if identityErr == nil {
			c.identity = identity
		}
		return queueError(CodeMessageTooLarge, "%v", err)
	default:
		_ = conn.Close()
		c.conn = nil
		return queueError(CodeQueueProcessUnavailable, "%v", err)
	}
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn = nil
	return err
}

func IsCode(err error, code string) bool {
	var queueErr *Error
	return errors.As(err, &queueErr) && queueErr.Code == code
}
