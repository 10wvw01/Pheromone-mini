package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/ipc"
	"triggerEngine/internal/process"
)

type queueService struct {
	sharedPayload any
	mu            sync.Mutex
	storage       *queueStorage
	subscriptions *subscriptionBook
	fault         error
}

// Run opens the deployment's Control SHM under flock and completes recovery
// before starting the Queue socket.
// Run 加载部署并运行 Queue 服务。
// 参数：ctx 为控制等待、取消和截止时间的上下文；path 为要访问的文件或套接字路径。
// 返回：操作失败原因，成功时为 nil。
func Run(ctx context.Context, path string) error {
	cfg, identity, err := loadQueueDeployment(path)
	if err != nil {
		return err
	}
	if cfg.Idempotency.MaxClientInstances >= uint64(int(^uint(0)>>1)) {
		return queueError(CodeInvalidArgument, "Queue Registry capacity overflows")
	}
	storage, err := openQueueStorageFormat(cfg, identity, int(cfg.Idempotency.MaxClientInstances)+1, process.Check, chainSharedQueuePath() != "")
	if err != nil {
		return err
	}
	defer storage.close()
	dirMode, socketMode, err := cfg.SocketModes()
	if err != nil {
		return err
	}
	listener, err := ipc.ListenUnixGroup(cfg.IPC.SocketPath, dirMode, socketMode, cfg.IPC.SocketGroup)
	if err != nil {
		return err
	}
	defer listener.Close()
	return serveQueue(ctx, listener, storage)
}

// serveQueue 接收 Unix IPC 连接并执行维护。
// 参数：ctx 为控制等待、取消和截止时间的上下文；listener 为接受客户端连接的监听器；storage 为指向 queueStorage 的引用。
// 返回：操作失败原因，成功时为 nil。
func serveQueue(ctx context.Context, listener net.Listener, storage *queueStorage) error {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	service := &queueService{storage: storage, subscriptions: newSubscriptionBook()}
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	workers.Add(1)
	go func() {
		defer workers.Done()
		service.maintain(ctx)
	}()
	if storage.tx != nil {
		socket := storage.cfg.IPC.SocketPath + ".shm"
		grantListener, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: socket, Net: "unixpacket"})
		if err != nil {
			return err
		}
		defer grantListener.Close()
		if err := os.Chmod(socket, 0600); err != nil {
			return err
		}
		closeGrant := context.AfterFunc(ctx, func() { _ = grantListener.Close() })
		defer closeGrant()
		workers.Add(2)
		go func() {
			defer workers.Done()
			if err := serveChainControlGrant(ctx, grantListener, storage.cfg.Instance.ControlSHMName); err != nil {
				slog.Error("shared Queue control descriptor listener", "error", err)
				cancel()
			}
		}()
		go func() {
			defer workers.Done()
			service.watchSharedEvents(ctx)
		}()
	}
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		workers.Add(1)
		go func(conn net.Conn) {
			defer workers.Done()
			if err := service.servePeer(ctx, conn); err != nil {
				slog.Debug("Queue peer disconnected", "error", err)
			}
		}(conn)
	}
}

// servePeer 处理单个 Queue 连接和关联订阅。
// 参数：parent 为控制等待、取消和截止时间的上下文；conn 为本次会话使用的底层连接。
// 返回：操作失败原因，成功时为 nil。
func (s *queueService) servePeer(parent context.Context, conn net.Conn) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	peer := &subscriptionPeer{outbox: make(chan QueueEvent, 64), disconnect: cancel}
	var writer sync.WaitGroup
	var once sync.Once
	err := ipc.ServeConnOrdered(ctx, conn, ipc.QueueProtocol, uint32(s.storage.cfg.Message.MaxFrameBytes),
		func(ctx context.Context, rpc *ipc.Peer, request ipc.IncomingRequest) (any, error) {
			once.Do(func() {
				writer.Add(1)
				go func() {
					defer writer.Done()
					for {
						select {
						case <-ctx.Done():
							return
						case event := <-peer.outbox:
							TraceReadable("send_start", event)
							payload, err := json.Marshal(event)
							if err != nil {
								cancel()
								return
							}
							if err := rpc.SendEvent(ipc.EventEnvelope{
								EventID: event.EventID, EventSequence: event.EventSequence,
								MessageType: event.EventType, QueueID: event.QueueID, QueueGeneration: event.QueueGeneration,
								Payload: payload,
							}); err != nil {
								cancel()
								return
							}
							TraceReadable("sent", event)
						}
					}
				}()
			})
			return s.handleContext(ctx, peer, request)
		})
	cancel()
	s.mu.Lock()
	cleanupCtx, stopCleanup := context.WithTimeout(context.Background(), time.Second)
	defer stopCleanup()
	cleanupErr := s.storage.withSharedTransaction(cleanupCtx, func() error {
		peer.closed = true
		for id, sub := range s.subscriptions.byID {
			if sub.peer == peer {
				s.unsubscribe(sub.queueID, id, peer)
			}
		}
		return nil
	})
	s.mu.Unlock()
	err = errors.Join(err, cleanupErr)
	writer.Wait()
	return err
}

// handle 校验请求并按账本状态执行或重放。
// 参数：peer 为请求所属的客户端会话；req 为本次调用的请求。
// 返回：与当前请求类型对应的值；操作失败原因，成功时为 nil。
func (s *queueService) handle(peer *subscriptionPeer, req ipc.IncomingRequest) (any, error) {
	return s.handleContext(context.Background(), peer, req)
}

func (s *queueService) handleContext(ctx context.Context, peer *subscriptionPeer, req ipc.IncomingRequest) (result any, callErr error) {
	trace := perftrace.Record{Request: req.RequestID, Operation: req.MessageType}
	perftrace.Detail("D04.lock_request", trace)
	s.mu.Lock()
	perftrace.Detail("D04.lock_acquired", trace)
	defer s.mu.Unlock()

	if s.storage.tx != nil && isSharedTaskOperation(req.MessageType) {
		return nil, queueRPCError(queueError(CodeInvalidArgument, "task operation requires shared Queue mapping"))
	}
	err := s.storage.withTracedSharedTransaction(ctx, trace, func() error {
		result, callErr = s.handleLocked(peer, req)
		if s.fault != nil {
			return s.fault
		}
		return nil
	})
	if err != nil && callErr == nil {
		callErr = queueRPCError(err)
	}
	return result, callErr
}

// handleLocked 执行已通过传输和事务边界检查的 Queue 请求。
func (s *queueService) handleLocked(peer *subscriptionPeer, req ipc.IncomingRequest) (any, error) {
	trace := perftrace.Record{Request: req.RequestID, Operation: req.MessageType}
	if s.fault != nil {
		return nil, queueRPCError(queueError(CodeQueueRecoveryFailed, "Queue requires restart after a failed durable decision"))
	}
	rawNow, err := ipc.MonotonicRawNowNS()
	if err != nil {
		return nil, err
	}
	now, err := ipc.MonotonicNowNS()
	if err != nil {
		return nil, err
	}
	perftrace.Detail("D05.admit_start", trace)
	ticket, cached, err := s.storage.ledger.admit(req, rawNow)
	perftrace.Detail("D05.admit_end", trace)
	if err != nil {
		return nil, queueRPCError(err)
	}
	// 已受理且已记录结果的请求走重放，避免再次执行存储变更。
	if cached != nil {
		return s.replay(peer, req.MessageType, cached, now)
	}
	if s.storage.beforeRequest != nil {
		s.storage.beforeRequest(req)
	}
	result, err := s.dispatch(peer, req, ticket, now)
	var qerr *Error
	if loadState(ticket.row) == ledgerPrepared || (errors.As(err, &qerr) && qerr.Code == CodeQueueRecoveryFailed) {
		// Recovery needs to resolve the durable decision before this request
		// can safely be replayed or another operation can reuse its slot.
		peer.disconnect()
		s.fault = err
		return nil, queueRPCError(err)
	}
	// 未由存储操作提交结果时，把当前响应补写到账本供后续重放。
	if loadState(ticket.row) == ledgerReserved {
		response := ledgerResponse{}
		if err != nil {
			rpcErr := queueRPCError(err)
			response.ErrorCode, response.ErrorMessage = rpcErr.Code, rpcErr.Message
		} else {
			response.Payload, err = json.Marshal(result)
			if err != nil {
				return nil, err
			}
		}
		perftrace.Detail("D05.resolve_start", trace)
		if resolveErr := s.storage.ledger.resolve(ticket, response); resolveErr != nil {
			return nil, queueRPCError(resolveErr)
		}
		perftrace.Detail("D05.resolve_end", trace)
	}
	if err != nil {
		return nil, queueRPCError(err)
	}
	switch req.MessageType {
	case "ACK", "REJECT", "RETIRE_TASK_OUTPUT", "TRANSFER":
		if err := s.reclaim(); err != nil {
			s.fault = err
			return nil, queueRPCError(err)
		}
	}
	return result, nil
}

// replay 返回或恢复已受理请求的结果。
// 参数：peer 为请求所属的客户端会话；operation 为要执行或重放的操作；cached 为指向 ledgerResponse 的引用；now 为用于计算时效的当前时间。
// 返回：与当前请求类型对应的值；操作失败原因，成功时为 nil。
func (s *queueService) replay(peer *subscriptionPeer, operation string, cached *ledgerResponse, now uint64) (any, error) {
	if cached.ErrorCode != "" {
		return nil, &ipc.RPCError{Code: cached.ErrorCode, Message: cached.ErrorMessage}
	}
	switch operation {
	// 重放领取响应前重新检查租约，防止把已过期的投递交给调用者。
	case "RECEIVE":
		var delivery Delivery
		if err := json.Unmarshal(cached.Payload, &delivery); err != nil {
			return nil, queueRPCError(err)
		}
		lane, err := s.lane(delivery.QueueID, delivery.QueueGeneration, false)
		if err != nil {
			return nil, queueRPCError(queueError(CodeRequestExpired, "cached Delivery is no longer available"))
		}
		row, err := lane.deliverySlot(delivery.DeliveryID)
		if err != nil || loadState(row) != SlotLeased || readLeaseDeadline(row) <= now {
			return nil, queueRPCError(queueError(CodeRequestExpired, "cached Delivery lease is no longer valid"))
		}
	case "SUBSCRIBE", "SUBSCRIBE_REGISTRY_EVENTS":
		var snapshot struct {
			SubscriptionID string `json:"subscription_id"`
		}
		if err := json.Unmarshal(cached.Payload, &snapshot); err != nil {
			return nil, queueRPCError(err)
		}
		if current := s.subscriptions.byID[snapshot.SubscriptionID]; current.peer != peer {
			return nil, queueRPCError(queueError(CodeRequestExpired, "cached subscription belongs to a closed connection"))
		}
	}
	return cached.Payload, nil
}

// queueRPCError 把错误转换为 Queue RPC 错误。
// 参数：err 为当前操作返回的错误。
// 返回：指向 ipc.RPCError 的引用。
func queueRPCError(err error) *ipc.RPCError {
	var qerr *Error
	if errors.As(err, &qerr) {
		return &ipc.RPCError{Code: qerr.Code, Message: qerr.Message}
	}
	return &ipc.RPCError{Code: CodeInternalError, Message: err.Error()}
}

// decodeQueuePayload 将 Queue 请求的负载解码为指定类型。
// 参数：req 为本次调用的请求。
// 返回：T 值；操作失败原因，成功时为 nil。
func decodeQueuePayload[T any](req ipc.IncomingRequest) (T, error) {
	var value T
	decoder := json.NewDecoder(bytes.NewReader(req.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return value, queueError(CodeInvalidArgument, "invalid %s payload: %v", req.MessageType, err)
	}
	return value, nil
}

// lane 按标识查找 lane。
// 参数：id 为当前记录或对象的标识；generation 为用于区分队列实例复用的代际；discover 为是否成功、命中或满足该函数所述条件。
// 返回：lane 的共享内存映射及布局；操作失败原因，成功时为 nil。
func (s *queueService) lane(id string, generation uint64, discover bool) (*laneMemory, error) {
	lane := s.storage.outputs[id]
	if id == TaskInputQueueID {
		lane = s.storage.input
	}
	if lane == nil {
		records, err := s.storage.registry.read()
		if err != nil {
			return nil, err
		}
		if entry, found := records[id]; found && s.storage.outputState(entry) == QueueStateRetired {
			return nil, queueError(CodeQueueRetired, "queue has been retired")
		}
		return nil, queueError(CodeQueueNotFound, "queue is not registered")
	}
	if generation != lane.layout.generation && !(id == TaskInputQueueID && discover && generation == 0) {
		return nil, queueError(CodeQueueGenerationMismatch, "queue generation differs")
	}
	return lane, nil
}
