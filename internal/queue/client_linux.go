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
	mu                  sync.Mutex
	path                string
	maxFrame            uint32
	identity            *ipc.RequestIdentity
	conn                *ipc.Conn
	pending             *ipc.QueueRequestEnvelope
	shared              *queueStorage
	sharedPending       *ipc.QueueRequestEnvelope
	sharedSubscriptions map[string]string
}

// NewClient 构造 Queue 客户端和请求身份。
// 参数：path 为要访问的文件或套接字路径；maxFrame 为帧正文允许的最大字节数。
// 返回：指向 Client 的引用；操作失败原因，成功时为 nil。
func NewClient(path string, maxFrame uint32) (*Client, error) {
	identity, err := ipc.NewRequestIdentity(ipc.QueueProtocol)
	if err != nil {
		return nil, err
	}
	return &Client{path: path, maxFrame: maxFrame, identity: identity}, nil
}

// Connection 取得可用的 Queue IPC 连接。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：指向 ipc.Conn 的引用；操作失败原因，成功时为 nil。
func (c *Client) Connection(ctx context.Context) (*ipc.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connect(ctx)
}

// connect 建立新的 Queue IPC 连接。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：指向 ipc.Conn 的引用；操作失败原因，成功时为 nil。
func (c *Client) connect(ctx context.Context) (*ipc.Conn, error) {
	if c.conn != nil {
		select {
		case <-c.conn.Done():
			c.conn = nil
			clear(c.sharedSubscriptions)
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

// Call 构造并发送一次 Queue 请求。
// 参数：ctx 为控制等待、取消和截止时间的上下文；method 为要调用的 RPC 方法名；request 为与当前请求类型对应的值；result 为当前操作结果。
// 返回：操作失败原因，成功时为 nil。
func (c *Client) Call(ctx context.Context, method string, request, result any) (callErr error) {
	if traceQueueCall(request) {
		at := perftrace.Now()
		start, end, trace := callTrace(request)
		if start != "" {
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

// traceQueueCall checks the request type before taking a timestamp, preserving
// the entry boundary for tracked calls without timing unrelated operations.
func traceQueueCall(request any) bool {
	if !perftrace.Enabled() {
		return false
	}
	switch request.(type) {
	case WriteRequest, TransferRequest:
		return true
	case AckRequest:
		return !perftrace.MainOnly()
	case ReceiveRequest:
		return perftrace.Detailed()
	default:
		return false
	}
}

// callRequest 发送已构造的请求信封。
// 参数：ctx 为控制等待、取消和截止时间的上下文；method 为要调用的 RPC 方法名；request 为与当前请求类型对应的值；result 为当前操作结果；at 为预期触发时刻；stage 为待记录或读取的跟踪阶段名称；trace 为用于关联过程事件的性能记录。
// 返回：操作失败原因，成功时为 nil。
func (c *Client) callRequest(ctx context.Context, method string, request, result any, at uint64, stage string, trace *perftrace.Record) error {
	if chainSharedQueuePath() != "" && isSharedTaskOperation(method) {
		return c.callSharedRequest(ctx, method, request, result, at, stage, trace)
	}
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
	err = c.call(ctx, conn, result)
	if err == nil && chainSharedQueuePath() != "" {
		if snapshot, ok := result.(*SubscriptionSnapshot); ok && method == "SUBSCRIBE" && snapshot.Mode == SubscriptionConsumer {
			if c.sharedSubscriptions == nil {
				c.sharedSubscriptions = make(map[string]string)
			}
			c.sharedSubscriptions[snapshot.QueueID] = snapshot.SubscriptionID
		}
	}
	return err
}

// Resume resolves a pending RPC before reconnect subscriptions are recreated.
// Callers that need its result should replay Call with the original payload.
// Resume 继续等待或重放已有的 Queue 请求。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：操作失败原因，成功时为 nil。
func (c *Client) Resume(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sharedPending != nil {
		return c.callShared(ctx, c.sharedPending.MessageType, nil, c.sharedPending.Payload, nil, 0, "", nil)
	}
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

// call 执行 Queue 调用并处理断线重连。
// 参数：ctx 为控制等待、取消和截止时间的上下文；conn 为本次会话使用的底层连接；result 为当前操作结果。
// 返回：操作失败原因，成功时为 nil。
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

// Close 关闭 Queue 客户端。
// 返回：操作失败原因，成功时为 nil。
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var err error
	if c.conn != nil {
		err = c.conn.Close()
		c.conn = nil
	}
	if c.shared != nil {
		err = errors.Join(err, c.shared.close())
		c.shared = nil
	}
	clear(c.sharedSubscriptions)
	return err
}

// IsCode 判断错误是否具有指定 Queue 状态码。
// 参数：err 为当前操作返回的错误；code 为机器可读的错误状态码。
// 返回：错误携带指定 Queue 错误码时为 true。
func IsCode(err error, code string) bool {
	var queueErr *Error
	return errors.As(err, &queueErr) && queueErr.Code == code
}
