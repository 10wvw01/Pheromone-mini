package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"sync"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/ipc"
	"triggerEngine/internal/process"
)

type queueService struct {
	mu            sync.Mutex
	storage       *queueStorage
	subscriptions *subscriptionBook
	fault         error
}

// Run opens the deployment's Control SHM under flock and completes recovery
// before starting the Queue socket.
func Run(ctx context.Context, path string) error {
	cfg, identity, err := loadQueueDeployment(path)
	if err != nil {
		return err
	}
	if cfg.Idempotency.MaxClientInstances >= uint64(int(^uint(0)>>1)) {
		return queueError(CodeInvalidArgument, "Queue Registry capacity overflows")
	}
	storage, err := openQueueStorageChecked(cfg, identity, int(cfg.Idempotency.MaxClientInstances)+1, process.Check)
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
			return s.handle(peer, request)
		})
	cancel()
	s.mu.Lock()
	peer.closed = true
	for id, sub := range s.subscriptions.byID {
		if sub.peer == peer {
			s.unsubscribe(sub.queueID, id, peer)
		}
	}
	s.mu.Unlock()
	writer.Wait()
	return err
}

func (s *queueService) handle(peer *subscriptionPeer, req ipc.IncomingRequest) (any, error) {
	trace := perftrace.Record{Request: req.RequestID, Operation: req.MessageType}
	perftrace.Detail("D04.lock_request", trace)
	s.mu.Lock()
	perftrace.Detail("D04.lock_acquired", trace)
	defer s.mu.Unlock()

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

func (s *queueService) replay(peer *subscriptionPeer, operation string, cached *ledgerResponse, now uint64) (any, error) {
	if cached.ErrorCode != "" {
		return nil, &ipc.RPCError{Code: cached.ErrorCode, Message: cached.ErrorMessage}
	}
	switch operation {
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

func queueRPCError(err error) *ipc.RPCError {
	var qerr *Error
	if errors.As(err, &qerr) {
		return &ipc.RPCError{Code: qerr.Code, Message: qerr.Message}
	}
	return &ipc.RPCError{Code: CodeInternalError, Message: err.Error()}
}

func decodeQueuePayload[T any](req ipc.IncomingRequest) (T, error) {
	var value T
	decoder := json.NewDecoder(bytes.NewReader(req.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return value, queueError(CodeInvalidArgument, "invalid %s payload: %v", req.MessageType, err)
	}
	return value, nil
}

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
