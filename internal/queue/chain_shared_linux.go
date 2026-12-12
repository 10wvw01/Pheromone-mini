//go:build linux

package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"os"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"triggerEngine/internal/ipc"
	"triggerEngine/internal/perftrace"
	"triggerEngine/internal/process"
)

// chainSharedQueuePath 启用同 UID 的链路验收数据面，配置由测试部署传入。
func chainSharedQueuePath() string { return os.Getenv("PHEROMONE_CHAIN_QUEUE_CONFIG") }

func isSharedTaskOperation(method string) bool {
	switch method {
	case "TRY_WRITE", "RECEIVE", "RENEW_LEASE", "TRANSFER", "ACK", "REJECT":
		return true
	default:
		return false
	}
}

func (s *queueStorage) withSharedTransaction(ctx context.Context, operation func() error) error {
	return s.withTracedSharedTransaction(ctx, perftrace.Record{}, operation)
}

func (s *queueStorage) withTracedSharedTransaction(ctx context.Context, trace perftrace.Record, operation func() error) error {
	if s.tx == nil {
		return operation()
	}
	s.readable = s.readable[:0]
	err := s.tx.runTraced(ctx, s.epoch, func() error {
		if err := s.refreshSharedOutputs(); err != nil {
			return err
		}
		if err := s.recoverSharedState(); err != nil {
			return err
		}
		atomic.AddUint32(&s.tx.state.Events, 1)
		s.markReadable(s.input)
		for _, lane := range s.outputs {
			s.markReadable(lane)
		}
		return nil
	}, operation, trace)
	if err == nil {
		for _, lane := range s.readable {
			if lane.data == nil {
				continue
			}
			signal, err := lane.eventSignal()
			if err == nil {
				wakeTrace := trace
				wakeTrace.Generation = lane.layout.generation
				wakeTrace.Sequence = uint64(signal.sequence())
				perftrace.Detail("queue.shared.readable_wake", wakeTrace)
				_ = signal.wake()
			}
		}
	}
	clear(s.readable)
	s.readable = s.readable[:0]
	return err
}

func (s *queueStorage) markReadable(lane *laneMemory) {
	if s.tx == nil || !DirectReadable() {
		return
	}
	signal, err := lane.eventSignal()
	if err == nil {
		atomic.AddUint32(signal.word, 1)
		s.readable = append(s.readable, lane)
	}
}

func (l *laneMemory) setSharedConsumer(id string) {
	field := l.data[88:sharedLaneHeaderSize]
	clear(field)
	copy(field, id)
}

func (l *laneMemory) sharedConsumer() string {
	return string(bytes.TrimRight(l.data[88:sharedLaneHeaderSize], "\x00"))
}

// watchSharedEvents 将共享事务的唤醒序号转换为现有订阅连接上的队列事件。
// 控制器仍按订阅初始快照和之后的事件消费。任务内容始终从映射读取。
func (s *queueService) watchSharedEvents(ctx context.Context) {
	signal := sharedSignal{word: &s.storage.tx.state.Events}
	observed := signal.sequence()
	for {
		if err := signal.wait(ctx, observed); err != nil {
			return
		}
		next := signal.sequence()
		if next == observed {
			continue
		}
		observed = next
		s.mu.Lock()
		err := s.storage.withTracedSharedTransaction(ctx, perftrace.Record{Operation: "NOTIFY"}, func() error {
			if s.fault != nil {
				return nil
			}
			publish := func(id string, lane *laneMemory) {
				snap := queueSnapshot(lane)
				if snap.ReadyCount != 0 && !DirectReadable() {
					s.subscriptions.publish(lane, id, EventReadable)
				}
				if snap.Writable {
					s.subscriptions.publish(lane, id, EventWritable)
				}
			}
			publish(TaskInputQueueID, s.storage.input)
			for id, lane := range s.storage.outputs {
				publish(id, lane)
			}
			s.subscriptions.publish(s.storage.input, TaskInputQueueID, EventJournalWritable)
			return nil
		})
		s.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// DirectReadable reports whether shared consumers use the lane-local wake path.
func DirectReadable() bool {
	return chainSharedQueuePath() != "" && os.Getenv("PHEROMONE_CHAIN_DIRECT_READABLE") == "1"
}

func (c *Client) attachShared(ctx context.Context) error {
	if _, err := c.connect(ctx); err != nil {
		return err
	}
	if c.shared == nil {
		cfg, identity, err := loadQueueDeployment(chainSharedQueuePath())
		if err != nil {
			return queueError(CodeQueueProcessUnavailable, "%v", err)
		}
		if cfg.IPC.SocketPath != c.path {
			return queueError(CodeInvalidArgument, "shared Queue configuration socket differs")
		}
		file, err := receiveChainControlGrant(ctx, c.path)
		if err != nil {
			return queueError(CodeQueueProcessUnavailable, "%v", err)
		}
		c.shared, err = openQueueStorageMapping(ctx, cfg, identity, int(cfg.Idempotency.MaxClientInstances)+1, process.Check, true, file)
		if err != nil {
			return queueError(CodeQueueProcessUnavailable, "%v", err)
		}
		perftrace.Mark("queue.shared.attached", perftrace.Record{Generation: c.shared.epoch})
		slog.Debug("Shared Queue control descriptor attached", "epoch", c.shared.epoch)
	}
	return nil
}

// ReadableWatch owns its lane mapping until Close returns.
type ReadableWatch struct {
	Wake     <-chan struct{}
	HasReady func() bool
	Close    func()
}

// WatchReadable owns an independent mapping for the lifetime of the subscription.
func (c *Client) WatchReadable(ctx, lifetime context.Context, snap SubscriptionSnapshot) (ReadableWatch, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !DirectReadable() {
		return ReadableWatch{HasReady: func() bool { return true }, Close: func() {}}, nil
	}
	if err := c.attachShared(ctx); err != nil {
		return ReadableWatch{}, err
	}
	var mapping *laneMemory
	var setupErr error
	err := c.shared.withSharedTransaction(ctx, func() error {
		mapping, setupErr = c.shared.mapReadable(snap)
		return nil
	})
	if err == nil {
		err = setupErr
	}
	if err != nil {
		return ReadableWatch{}, err
	}
	return startReadableWatch(lifetime, snap, mapping)
}

func startReadableWatch(lifetime context.Context, snap SubscriptionSnapshot, mapping *laneMemory) (ReadableWatch, error) {
	signal, err := mapping.eventSignal()
	if err != nil {
		_ = mapping.close()
		return ReadableWatch{}, err
	}
	watch, cancel := context.WithCancel(lifetime)
	ready := make(chan struct{}, 1)
	done := make(chan struct{})
	var stop sync.Once
	go func() {
		defer close(done)
		defer close(ready)
		for {
			observed := signal.sequence()
			if mapping.hasReady() {
				select {
				case ready <- struct{}{}:
					perftrace.Detail("queue.shared.readable_observed", perftrace.Record{
						Queue: snap.QueueID, Generation: snap.QueueGeneration, Sequence: uint64(observed),
					})
					// Let the notified consumer run before this goroutine
					// reenters the blocking futex syscall.
					runtime.Gosched()
				default:
				}
			}
			if err := signal.wait(watch, observed); err != nil {
				return
			}
		}
	}()
	return ReadableWatch{
		Wake:     ready,
		HasReady: mapping.hasReady,
		Close: func() {
			stop.Do(func() {
				cancel()
				_ = signal.publish()
				<-done
				_ = mapping.close()
			})
		},
	}, nil
}

func (s *queueStorage) mapReadable(snap SubscriptionSnapshot) (*laneMemory, error) {
	records, err := s.registry.read()
	if err != nil {
		return nil, err
	}
	entry, ok := records[snap.QueueID]
	if !ok || entry.generation != snap.QueueGeneration || loadState(s.registry.row(entry)) != registryPublished {
		return nil, queueError(CodeQueueRetired, "readable subscription lane changed")
	}
	layout := s.outputLayout(entry)
	if snap.QueueID == TaskInputQueueID {
		layout = s.input.layout
	}
	mapping, err := openLaneMemory(entry.shmName, layout, false)
	if err != nil {
		return nil, err
	}
	if mapping.sharedConsumer() != snap.SubscriptionID {
		_ = mapping.close()
		return nil, queueError(CodeSubscriptionRequired, "readable subscription changed")
	}
	return mapping, nil
}

func (l *laneMemory) hasReady() bool {
	if loadState(l.data[laneStateOffset:]) != laneActive {
		return false
	}
	for index := uint32(0); index < l.layout.capacity; index++ {
		slot, _ := l.slot(index)
		if loadState(slot) == SlotReady {
			return true
		}
	}
	return false
}

func (c *Client) callSharedRequest(ctx context.Context, method string, request, result any, at uint64, stage string, trace *perftrace.Record) error {
	payload, err := json.Marshal(request)
	if err != nil {
		return err
	}
	// JSON normalizes malformed UTF-8. Use the decoder whenever that
	// normalization could make the typed value differ from its fingerprint.
	if bytes.Contains(payload, []byte(`\ufffd`)) {
		request = nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.callShared(ctx, method, request, payload, result, at, stage, trace)
}

// callShared 执行链路验收夹具的本地共享事务。Socket 只用于控制连接和订阅。
// 调用者已持有 Client.mu。
func (c *Client) callShared(ctx context.Context, method string, request any, payload []byte, result any, at uint64, stage string, trace *perftrace.Record) error {
	if err := c.attachShared(ctx); err != nil {
		return err
	}
	if c.sharedPending == nil {
		req, err := c.identity.NewQueueRequestEncoded(method, payload)
		if err != nil {
			return err
		}
		c.sharedPending = &req
	} else if c.sharedPending.MessageType != method || !bytes.Equal(c.sharedPending.Payload, payload) {
		return queueError(CodeQueueProcessUnavailable, "the prior shared request needs replay")
	}
	req := *c.sharedPending
	if trace != nil {
		trace.Request = req.RequestID
		perftrace.Save(at, stage, *trace)
	}
	incoming := ipc.IncomingRequest{
		Protocol: ipc.QueueProtocol, ClientInstanceID: req.ClientInstanceID, RequestID: req.RequestID,
		RequestSequence: req.RequestSequence, RequestCreatedMonotonicRawNS: req.RequestCreatedMonotonicRawNS,
		MessageType: req.MessageType, Payload: req.Payload,
	}
	var value any
	var callErr error
	detail := perftrace.Record{Request: req.RequestID, Operation: method}
	perftrace.Detail("queue.shared.transaction_request", detail)
	err := c.shared.withTracedSharedTransaction(ctx, detail, func() error {
		perftrace.Detail("queue.shared.transaction_enter", detail)
		if err := c.shared.refreshOutputsIfChanged(); err != nil {
			return err
		}
		peer := &subscriptionPeer{disconnect: func() {}}
		service := &queueService{storage: c.shared, subscriptions: newSubscriptionBook(), sharedPayload: request}
		consumer := func(id string, lane *laneMemory) {
			if token := lane.sharedConsumer(); token != "" {
				sub := subscription{id: token, queueID: id, mode: SubscriptionConsumer, peer: &subscriptionPeer{}}
				if c.sharedSubscriptions[id] == token {
					sub.peer = peer
				}
				service.subscriptions.consumers[id] = sub
			}
		}
		consumer(TaskInputQueueID, c.shared.input)
		for id, lane := range c.shared.outputs {
			consumer(id, lane)
		}
		value, callErr = service.handleLocked(peer, incoming)
		if service.fault != nil {
			return service.fault
		}
		if callErr == nil {
			switch method {
			case "TRY_WRITE":
				if !DirectReadable() {
					atomic.AddUint32(&c.shared.tx.state.Events, 1)
				}
			case "TRANSFER", "ACK", "REJECT":
				atomic.AddUint32(&c.shared.tx.state.Events, 1)
			}
		}
		return nil
	})
	perftrace.Detail("queue.shared.transaction_return", detail)
	if err != nil {
		_ = c.shared.close()
		c.shared = nil
		return queueError(CodeQueueProcessUnavailable, "%v", err)
	}
	var remote *ipc.RPCError
	if errors.As(callErr, &remote) {
		if remote.Code != CodeRequestLedgerFull {
			c.sharedPending = nil
		}
		return &Error{Code: remote.Code, Message: remote.Message, RequestID: req.RequestID}
	}
	c.sharedPending = nil
	if callErr != nil {
		return callErr
	}
	slog.Debug("Shared Queue operation completed", "method", method, "request_id", req.RequestID, "result", value)
	if result == nil {
		return nil
	}
	if replay, ok := value.(json.RawMessage); ok {
		return json.Unmarshal(replay, result)
	}
	out := reflect.ValueOf(result)
	if out.Kind() != reflect.Pointer || out.IsNil() || out.Elem().Type() != reflect.TypeOf(value) {
		return queueError(CodeInvalidArgument, "unsupported shared Queue response type")
	}
	out.Elem().Set(reflect.ValueOf(value))
	return nil
}

// serveChainControlGrant hands a freshly opened control descriptor to each
// same-UID chain participant. It never accepts caller-supplied file paths.
func serveChainControlGrant(ctx context.Context, listener *net.UnixListener, name string) error {
	path, err := sharedMemoryPath(name)
	if err != nil {
		return err
	}
	for {
		conn, err := listener.AcceptUnix()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if err := sendChainControlGrant(conn, path); err != nil {
			slog.Debug("Queue shared control grant rejected", "error", err)
		}
		_ = conn.Close()
	}
}

func sendChainControlGrant(conn *net.UnixConn, path string) error {
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	var cred *syscall.Ucred
	var socketErr error
	if err := raw.Control(func(fd uintptr) {
		cred, socketErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}); err != nil {
		return err
	}
	if socketErr != nil {
		return socketErr
	}
	if cred.Uid != uint32(os.Geteuid()) {
		return errors.New("shared Queue fixture requires the Queue UID")
	}
	file, err := os.OpenFile(path, os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := conn.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	return ipc.SendSharedDescriptor(conn, file, []byte(chainControlGrant))
}

const chainControlGrant = "pheromone-chain-control-v1"

func receiveChainControlGrant(ctx context.Context, socket string) (*os.File, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unixpacket", socket+".shm")
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	metadata := make([]byte, len(chainControlGrant))
	file, n, err := ipc.ReceiveSharedDescriptor(conn.(*net.UnixConn), metadata)
	if err != nil {
		return nil, err
	}
	if string(metadata[:n]) != chainControlGrant {
		_ = file.Close()
		return nil, errors.New("shared Queue control descriptor protocol mismatch")
	}
	return file, nil
}
