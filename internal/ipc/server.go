package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"triggerEngine/internal/perftrace"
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

// Protocol 取得服务端连接采用的协议。
// 返回：当前连接所用 IPC 协议枚举。
func (p *Peer) Protocol() ProtocolKind { return p.protocol }

// SendEvent 向客户端发送异步事件。
// 参数：event 为待处理的事件。
// 返回：操作失败原因，成功时为 nil。
func (p *Peer) SendEvent(event EventEnvelope) error {
	if p == nil || p.conn == nil {
		return ErrConnectionClosed
	}
	if event.ProtocolVersion == 0 {
		event.ProtocolVersion = ProtocolVersion
	}
	if event.ProtocolVersion != ProtocolVersion || !validEventType(p.protocol, event.MessageType) || event.EventID == "" || event.EventSequence == 0 || !objectPayload(event.Payload) ||
		(p.protocol == NodeProtocol && (event.QueueID != "" || event.QueueGeneration != 0)) {
		return fmt.Errorf("%w: invalid event envelope", ErrInvalidEnvelope)
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("ipc: marshal event: %w", err)
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if err := WriteFrame(p.conn, body, p.maxFrame); err != nil {
		// A failed write may have placed part of the frame on the stream.
		_ = p.conn.Close()
		return fmt.Errorf("ipc: send event: %w", err)
	}
	return nil
}

type RPCError struct {
	Code    string
	Message string
}

// Error 格式化 RPC 错误文本。
// 返回：用于日志或调用方诊断的错误文本。
func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	return e.Code + ": " + e.Message
}

// ServeConn serves one full-duplex IPC connection. Requests may execute
// concurrently; response frames are serialized and matched by RequestID.
// ServeConn 并发处理连接上的 IPC 请求。
// 参数：ctx 为控制等待、取消和截止时间的上下文；conn 为本次会话使用的底层连接；protocol 为ProtocolKind 值；maxFrameBytes 为允许的帧正文最大字节数；handler 为Handler 值。
// 返回：操作失败原因，成功时为 nil。
func ServeConn(ctx context.Context, conn net.Conn, protocol ProtocolKind, maxFrameBytes uint32, handler Handler) error {
	return serveConn(ctx, conn, protocol, maxFrameBytes, handler, false)
}

// ServeConnOrdered admits requests in wire order. Queue uses it so a freshly
// connected client cannot establish its sequence watermark out of order.
// ServeConnOrdered 按接收顺序处理连接上的 IPC 请求。
// 参数：ctx 为控制等待、取消和截止时间的上下文；conn 为本次会话使用的底层连接；protocol 为ProtocolKind 值；maxFrameBytes 为允许的帧正文最大字节数；handler 为Handler 值。
// 返回：操作失败原因，成功时为 nil。
func ServeConnOrdered(ctx context.Context, conn net.Conn, protocol ProtocolKind, maxFrameBytes uint32, handler Handler) error {
	return serveConn(ctx, conn, protocol, maxFrameBytes, handler, true)
}

// serveConn 执行服务端读帧、解码及处理循环。
// 参数：ctx 为控制等待、取消和截止时间的上下文；conn 为本次会话使用的底层连接；protocol 为ProtocolKind 值；maxFrameBytes 为允许的帧正文最大字节数；handler 为Handler 值；ordered 为是否成功、命中或满足该函数所述条件。
// 返回：操作失败原因，成功时为 nil。
func serveConn(ctx context.Context, conn net.Conn, protocol ProtocolKind, maxFrameBytes uint32, handler Handler, ordered bool) error {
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
		var received uint64
		if perftrace.Detailed() {
			received = perftrace.Now()
		}
		request, err := decodeRequest(protocol, body)
		perftrace.Save(received, "D04.arrived", perftrace.Record{Request: request.RequestID, Operation: request.MessageType})
		if err != nil {
			var rpcErr *RPCError
			if errors.As(err, &rpcErr) {
				response := ResponseEnvelope{
					ProtocolVersion: ProtocolVersion,
					RequestID:       request.RequestID,
					MessageType:     "RESPONSE",
					ErrorCode:       rpcErr.Code,
					ErrorMessage:    rpcErr.Message,
				}
				serveErr = peer.sendResponse(response)
				if serveErr == nil {
					continue
				}
			} else {
				serveErr = err
			}
			break
		}
		handle := func(req IncomingRequest) {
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
			perftrace.Detail("rpc.server_response", perftrace.Record{Request: req.RequestID, Operation: req.MessageType, Result: response.ErrorCode})
			if err := peer.sendResponse(response); err != nil {
				_ = conn.Close()
			}
		}
		if ordered {
			handle(request)
		} else {
			wg.Add(1)
			go func(req IncomingRequest) {
				defer wg.Done()
				handle(req)
			}(request)
		}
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

// sendResponse 编码并发送请求的成功或失败响应。
// 参数：response 为需要发送或填充的响应。
// 返回：操作失败原因，成功时为 nil。
func (p *Peer) sendResponse(response ResponseEnvelope) error {
	frame, err := json.Marshal(response)
	if err != nil {
		return err
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return WriteFrame(p.conn, frame, p.maxFrame)
}

// decodeRequest 把原始帧解码为内部请求表示。
// 参数：protocol 为ProtocolKind 值；body 为待解析或发送的消息正文。
// 返回：解码后的统一请求表示及协议或格式错误。
func decodeRequest(protocol ProtocolKind, body []byte) (IncomingRequest, error) {
	switch protocol {
	case NodeProtocol:
		var req NodeRequestEnvelope
		if err := decodeEnvelope(body, &req, "protocol_version", "client_instance_id", "request_sequence", "request_id", "message_type", "payload"); err != nil {
			return IncomingRequest{}, fmt.Errorf("ipc: decode Node request: %w", err)
		}
		version := req.ProtocolVersion
		req.ProtocolVersion = ProtocolVersion
		if err := ValidateNodeRequest(req); err != nil {
			return IncomingRequest{}, err
		}
		return checkRequestVersion(version, IncomingRequest{
			Protocol: NodeProtocol, ClientInstanceID: req.ClientInstanceID,
			RequestSequence: req.RequestSequence, RequestID: req.RequestID,
			MessageType: req.MessageType, Payload: req.Payload,
		})
	case QueueProtocol:
		var req QueueRequestEnvelope
		if err := decodeEnvelope(body, &req, "protocol_version", "client_instance_id", "request_sequence", "request_created_monotonic_raw_ns", "request_id", "message_type", "payload"); err != nil {
			return IncomingRequest{}, fmt.Errorf("ipc: decode Queue request: %w", err)
		}
		version := req.ProtocolVersion
		req.ProtocolVersion = ProtocolVersion
		if err := ValidateQueueRequest(req); err != nil {
			return IncomingRequest{}, err
		}
		return checkRequestVersion(version, IncomingRequest{
			Protocol: QueueProtocol, ClientInstanceID: req.ClientInstanceID,
			RequestSequence: req.RequestSequence, RequestCreatedMonotonicRawNS: req.RequestCreatedMonotonicRawNS,
			RequestID: req.RequestID, MessageType: req.MessageType, Payload: req.Payload,
		})
	default:
		return IncomingRequest{}, ErrProtocolMismatch
	}
}

// checkRequestVersion 检查请求版本是否受支持。
// 参数：version 为待校验的协议或布局版本；req 为本次调用的请求。
// 返回：供服务端处理或构造错误响应的请求，以及版本校验错误。
func checkRequestVersion(version uint16, req IncomingRequest) (IncomingRequest, error) {
	if version == 0 {
		return IncomingRequest{}, fmt.Errorf("%w: missing or zero protocol_version", ErrInvalidEnvelope)
	}
	if version != ProtocolVersion {
		return req, &RPCError{
			Code:    "PROTOCOL_VERSION_UNSUPPORTED",
			Message: fmt.Sprintf("unsupported protocol version %d", version),
		}
	}
	return req, nil
}
