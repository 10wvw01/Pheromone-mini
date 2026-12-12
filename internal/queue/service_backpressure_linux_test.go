package queue

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"triggerEngine/internal/config"
	"triggerEngine/internal/ipc"
)

// openServiceFixture 构建并启动 Queue 服务测试夹具。
// 参数：t 为测试上下文，用于断言及清理；suffix 为该操作生成或使用的文本。
// 返回：控制等待、取消和截止时间的上下文；config.QueueProcessConfig 值；controlIdentity 值。
func openServiceFixture(t *testing.T, suffix string) (context.Context, config.QueueProcessConfig, controlIdentity) {
	t.Helper()
	return openServiceFixtureConfigured(t, suffix, nil)
}

// openServiceFixtureConfigured 按给定设置构建 Queue 服务夹具。
// 参数：t 为测试上下文，用于断言及清理；suffix 为该操作生成或使用的文本；configure 为用于该步骤的回调 func(*config.QueueProcessConfig)。
// 返回：控制等待、取消和截止时间的上下文；config.QueueProcessConfig 值；controlIdentity 值。
func openServiceFixtureConfigured(t *testing.T, suffix string, configure func(*config.QueueProcessConfig)) (context.Context, config.QueueProcessConfig, controlIdentity) {
	t.Helper()
	cfg := testStorageConfig(t, suffix)
	cfg.TaskInput.MaxInflight, cfg.TaskInput.LeaseDurationMS = 2, 150
	cfg.TaskOutput.CapacitySlotsPerProcess, cfg.TaskOutput.MaxInflightPerProcess, cfg.TaskOutput.LeaseDurationMS = 1, 1, 10_000
	cfg.Message.MaxFrameBytes = 4096
	cfg.TransferJournal.CapacityRecords = 1
	cfg.Idempotency = config.IdempotencyConfig{
		MaxClientInstances: 8, RequestResultCacheEntriesPerClient: 16, MaxOutstandingRequestsPerClient: 2,
		MaxRequestSequenceWindow: 4, RequestResultRetentionMS: 60_000,
	}
	if configure != nil {
		configure(&cfg)
	}
	cfg.IPC.SocketPath = filepath.Join(t.TempDir(), "queue.sock")
	identity := controlIdentity{}
	storage, err := openQueueStorage(cfg, identity, 4)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", cfg.IPC.SocketPath)
	if err != nil {
		_ = storage.close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan error, 1)
	go func() { done <- serveQueue(ctx, listener, storage) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		records, err := storage.registry.read()
		if err != nil {
			t.Error(err)
		}
		if err := storage.close(); err != nil {
			t.Error(err)
		}
		for _, record := range records {
			if record.kind == QueueTypeTaskOutput {
				if err := unlinkIfPresent(record.shmName); err != nil {
					t.Error(err)
				}
			}
		}
	})
	return ctx, cfg, identity
}

// checkQueueCode 断言返回指定 Queue 错误码。
// 参数：t 为测试上下文，用于断言及清理；err 为当前操作返回的错误；code 为机器可读的错误状态码。
func checkQueueCode(t *testing.T, err error, code string) {
	t.Helper()
	if !IsCode(err, code) {
		t.Fatalf("Queue error = %v, want %s", err, code)
	}
}

// TestQueueBackpressureReleasesCapacityAndJournal 验证背压解除后容量和日志空间可继续使用。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueBackpressureReleasesCapacityAndJournal(t *testing.T) {
	ctx, cfg, identity := openServiceFixture(t, "service-pressure")
	node := newServiceTestClient(t, cfg)
	targetA, targetB := newServiceTestClient(t, cfg), newServiceTestClient(t, cfg)
	observer := newServiceTestClient(t, cfg)
	connection, err := observer.Connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var input, watch SubscriptionSnapshot
	callService(t, ctx, node, "SUBSCRIBE", SubscribeRequest{
		QueueID: TaskInputQueueID, SubscriberID: "node", Mode: SubscriptionConsumer, EventMask: []string{EventJournalWritable, EventReadable},
	}, &input)
	callService(t, ctx, observer, "SUBSCRIBE", SubscribeRequest{
		QueueID: TaskInputQueueID, QueueGeneration: input.QueueGeneration, SubscriberID: "source",
		Mode: SubscriptionObserver, EventMask: []string{EventWritable},
	}, &watch)

	create := func(id string, client *Client) (QueueDescriptor, SubscriptionSnapshot) {
		t.Helper()
		deployment := (&queueStorage{identity: identity}).descriptor(registryRecord{}, "")
		var out QueueDescriptor
		callService(t, ctx, node, "CREATE_TASK_OUTPUT", CreateTaskOutputRequest{
			ProcessID: id, PID: 11, StartTicks: 21, NodeBootID: deployment.NodeBootID, ConfigDigest: deployment.ConfigDigest,
		}, &out)
		var snap SubscriptionSnapshot
		callService(t, ctx, client, "SUBSCRIBE", SubscribeRequest{
			QueueID: out.QueueID, QueueGeneration: out.QueueGeneration, SubscriberID: id,
			Mode: SubscriptionConsumer, EventMask: []string{EventReadable},
		}, &snap)
		return out, snap
	}
	a, aSnapshot := create("a", targetA)
	b, _ := create("b", targetB)
	for i := 1; i <= 2; i++ {
		callService(t, ctx, observer, "TRY_WRITE", WriteRequest{
			QueueID: input.QueueID, QueueGeneration: input.QueueGeneration, Task: serviceTask(i),
		}, nil)
	}
	checkQueueCode(t, observer.Call(ctx, "TRY_WRITE", WriteRequest{
		QueueID: input.QueueID, QueueGeneration: input.QueueGeneration, Task: serviceTask(3),
	}, nil), CodeQueueFull)
	var first, second Delivery
	read := ReceiveRequest{QueueID: input.QueueID, QueueGeneration: input.QueueGeneration, SubscriptionID: input.SubscriptionID}
	callService(t, ctx, node, "RECEIVE", read, &first)
	callService(t, ctx, node, "RECEIVE", read, &second)
	checkQueueCode(t, node.Call(ctx, "RECEIVE", read, nil), CodeInflightLimitReached)
	transfer := func(source Delivery, target QueueDescriptor) TransferRequest {
		return TransferRequest{
			SourceQueueID: input.QueueID, SourceQueueGeneration: input.QueueGeneration, SourceDeliveryID: source.DeliveryID,
			TargetQueueID: target.QueueID, TargetQueueGeneration: target.QueueGeneration, TargetProcessID: target.OwnerProcessID,
		}
	}
	callService(t, ctx, node, "TRANSFER", transfer(first, a), nil)
	checkQueueCode(t, node.Call(ctx, "TRANSFER", transfer(second, a), nil), CodeQueueFull)
	checkQueueCode(t, node.Call(ctx, "TRANSFER", transfer(second, b), nil), CodeTransferJournalFull)
	var accepted Delivery
	callService(t, ctx, targetA, "RECEIVE", ReceiveRequest{
		QueueID: a.QueueID, QueueGeneration: a.QueueGeneration, SubscriptionID: aSnapshot.SubscriptionID,
	}, &accepted)
	callService(t, ctx, targetA, "ACK", AckRequest{
		QueueID: a.QueueID, QueueGeneration: a.QueueGeneration, DeliveryID: accepted.DeliveryID,
	}, nil)
	select {
	case event := <-connection.Events():
		if event.MessageType != EventWritable || event.EventSequence <= watch.EventSequence {
			t.Fatalf("capacity event = %+v", event)
		}
	case <-ctx.Done():
		t.Fatal("Input capacity was not advertised")
	}
	callService(t, ctx, node, "TRANSFER", transfer(second, b), nil)
	callService(t, ctx, observer, "TRY_WRITE", WriteRequest{
		QueueID: input.QueueID, QueueGeneration: input.QueueGeneration, Task: serviceTask(3),
	}, nil)
}

// TestQueueSubscriptionAndReceiveReplay 验证订阅和领取投递的重放。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueSubscriptionAndReceiveReplay(t *testing.T) {
	ctx, cfg, _ := openServiceFixture(t, "service-subscription")
	socket := cfg.IPC.SocketPath
	consumer, err := ipc.DialUnix(ctx, socket, ipc.QueueProtocol, uint32(cfg.Message.MaxFrameBytes))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	id, err := ipc.NewRequestIdentity(ipc.QueueProtocol)
	if err != nil {
		t.Fatal(err)
	}
	rpc := func(op string, payload any, response any) (ipc.QueueRequestEnvelope, error) {
		req, err := id.NewQueueRequest(op, payload)
		if err != nil {
			t.Fatal(err)
		}
		return req, consumer.CallQueue(ctx, req, response)
	}
	writer, second := newServiceTestClient(t, cfg), newServiceTestClient(t, cfg)
	write := WriteRequest{QueueID: TaskInputQueueID, QueueGeneration: 1, Task: serviceTask(1)}
	callService(t, ctx, writer, "TRY_WRITE", write, nil)
	subscribe := SubscribeRequest{QueueID: TaskInputQueueID, SubscriberID: "node", Mode: SubscriptionConsumer, EventMask: []string{EventReadable}}
	var snapshot SubscriptionSnapshot
	if _, err := rpc("SUBSCRIBE", subscribe, &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.ReadyCount != 1 || snapshot.QueueGeneration == 0 {
		t.Fatalf("initial subscription failed to observe committed write: %+v", snapshot)
	}
	select {
	case event := <-consumer.Events():
		if event.MessageType != EventReadable || event.EventSequence <= snapshot.EventSequence {
			t.Fatalf("initial READABLE = %+v", event)
		}
	case <-ctx.Done():
		t.Fatal("initial READABLE missing")
	}
	checkQueueCode(t, second.Call(ctx, "SUBSCRIBE", subscribe, nil), CodeSubscriberExists)
	subscribe.QueueGeneration = snapshot.QueueGeneration + 1
	checkQueueCode(t, second.Call(ctx, "SUBSCRIBE", subscribe, nil), CodeQueueGenerationMismatch)
	subscribe.QueueGeneration = 0
	subscribe.Mode, subscribe.EventMask = SubscriptionObserver, []string{EventWritable}
	checkQueueCode(t, second.Call(ctx, "SUBSCRIBE", subscribe, nil), CodeQueueGenerationMismatch)
	subscribe.QueueGeneration = snapshot.QueueGeneration
	for _, client := range []*Client{writer, second} {
		var observer SubscriptionSnapshot
		callService(t, ctx, client, "SUBSCRIBE", subscribe, &observer)
		checkQueueCode(t, client.Call(ctx, "RECEIVE", ReceiveRequest{
			QueueID: observer.QueueID, QueueGeneration: observer.QueueGeneration, SubscriptionID: observer.SubscriptionID,
		}, nil), CodeSubscriptionRequired)
	}

	read := ReceiveRequest{QueueID: snapshot.QueueID, QueueGeneration: snapshot.QueueGeneration, SubscriptionID: snapshot.SubscriptionID}
	var delivery, replay Delivery
	original, err := rpc("RECEIVE", read, &delivery)
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.CallQueue(ctx, original, &replay); err != nil || replay != delivery {
		t.Fatalf("live Receive replay = %+v, %v", replay, err)
	}
	select {
	case <-consumer.Events():
	case <-ctx.Done():
		t.Fatal("expired Delivery did not become readable")
	}
	err = consumer.CallQueue(ctx, original, nil)
	if remote, ok := err.(*ipc.RemoteError); !ok || remote.Code != CodeRequestExpired {
		t.Fatalf("expired Receive replay = %v", err)
	}
	if _, err := rpc("RECEIVE", read, &replay); err != nil || replay.Task != delivery.Task ||
		replay.Attempt != delivery.Attempt+1 || replay.DeliveryID == delivery.DeliveryID {
		t.Fatalf("expired Delivery was not redelivered = %+v, %v", replay, err)
	}
	if err := consumer.Close(); err != nil {
		t.Fatal(err)
	}
	subscribe.Mode, subscribe.EventMask = SubscriptionConsumer, []string{EventReadable}
	for {
		err := second.Call(ctx, "SUBSCRIBE", subscribe, &snapshot)
		if err == nil {
			break
		}
		checkQueueCode(t, err, CodeSubscriberExists)
		if ctx.Err() != nil {
			t.Fatal("old subscription not released")
		}
		time.Sleep(time.Millisecond)
	}
}

// serviceTask 构造供服务测试使用的任务。
// 参数：i 为该操作所述的数值。
// 返回：ForwardTask 值。
func serviceTask(i int) ForwardTask {
	return ForwardTask{
		TaskID: fmt.Sprintf("service:%d", i), SourceProcessID: "source", AppName: "app", FuncName: "f",
		SOName: "f.so", DataAddr: "mock://batch/value", SessionID: "session",
	}
}

// TestQueueSubscriptionSnapshotRaceAndOverflow 验证订阅快照竞争和事件溢出。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueSubscriptionSnapshotRaceAndOverflow(t *testing.T) {
	ctx, cfg, identity := openServiceFixture(t, "snapshot-overflow")
	writer, watcher := newServiceTestClient(t, cfg), newServiceTestClient(t, cfg)

	var snapshot SubscriptionSnapshot
	sub := SubscribeRequest{
		QueueID: TaskInputQueueID, SubscriberID: "consumer", Mode: SubscriptionConsumer, EventMask: []string{EventReadable},
	}
	done := make(chan error, 1)
	go func() {
		done <- writer.Call(ctx, "TRY_WRITE", WriteRequest{
			QueueID: TaskInputQueueID, QueueGeneration: 1, Task: serviceTask(1),
		}, nil)
	}()
	conn, err := watcher.Connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	callService(t, ctx, watcher, "SUBSCRIBE", sub, &snapshot)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if snapshot.ReadyCount == 0 {
		select {
		case event := <-conn.Events():
			if event.MessageType != EventReadable || event.EventSequence <= snapshot.EventSequence {
				t.Fatalf("write was absent from snapshot and next event was invalid: %+v", event)
			}
		case <-ctx.Done():
			t.Fatal("write was absent from both snapshot and event stream")
		}
	}
	callService(t, ctx, watcher, "UNSUBSCRIBE", UnsubscribeRequest{
		QueueID: snapshot.QueueID, SubscriptionID: snapshot.SubscriptionID,
	}, nil)

	// Do not drain the registry stream. The real UDS reader and Queue outbox
	// are bounded and must end the connection rather than lose final state.
	register := RegistrySubscribeRequest{SubscriberID: "slow", WatcherRole: "NODE_TASK_WATCHER"}
	var registry RegistrySnapshot
	callService(t, ctx, watcher, "SUBSCRIBE_REGISTRY_EVENTS", register, &registry)
	deployment := (&queueStorage{identity: identity}).descriptor(registryRecord{}, "")
	create := CreateTaskOutputRequest{
		ProcessID: "target", PID: 11, StartTicks: 21, NodeBootID: deployment.NodeBootID, ConfigDigest: deployment.ConfigDigest,
	}
	for i := 0; i < 256; i++ {
		callService(t, ctx, writer, "CREATE_TASK_OUTPUT", create, nil)
		select {
		case <-conn.Done():
			i = 256
		default:
		}
	}
	select {
	case <-conn.Done():
	case <-ctx.Done():
		t.Fatal("slow registry subscriber remained connected")
	}
	var reconciled RegistrySnapshot
	callService(t, ctx, watcher, "SUBSCRIBE_REGISTRY_EVENTS", register, &reconciled)
	if reconciled.SubscriptionID == registry.SubscriptionID || len(reconciled.Queues) != 1 ||
		reconciled.Queues[0].OwnerProcessID != create.ProcessID {
		t.Fatalf("reconnect did not restore registry snapshot: %+v", reconciled)
	}
	for range 2 {
		callService(t, ctx, watcher, "UNSUBSCRIBE_REGISTRY_EVENTS", RegistryUnsubscribeRequest{SubscriptionID: reconciled.SubscriptionID}, nil)
	}
}

// TestConcurrentQueueWritersAndUnreservedCapacityHints 验证并发写入与容量提示的非预留语义。
// 参数：t 为测试上下文，用于断言及清理。
func TestConcurrentQueueWritersAndUnreservedCapacityHints(t *testing.T) {
	ctx, cfg, _ := openServiceFixtureConfigured(t, "concurrent-writers", func(cfg *config.QueueProcessConfig) {
		cfg.TaskInput.CapacitySlots = 4
		cfg.TaskInput.MaxInflight = 4
		cfg.TaskInput.LeaseDurationMS = 10000
	})
	const writers = 6
	clients := make([]*Client, writers)
	for i := range clients {
		clients[i] = newServiceTestClient(t, cfg)
		var snapshot SubscriptionSnapshot
		callService(t, ctx, clients[i], "SUBSCRIBE", SubscribeRequest{
			QueueID: TaskInputQueueID, QueueGeneration: 1, SubscriberID: fmt.Sprintf("writer-%d", i),
			Mode: SubscriptionObserver, EventMask: []string{EventWritable},
		}, &snapshot)
		if snapshot.AvailableSlots != 4 || snapshot.AvailableBytes != 4*cfg.Message.MaxPayloadBytes {
			t.Fatalf("initial capacity = %+v", snapshot)
		}
	}
	type result struct {
		task ForwardTask
		err  error
	}
	results := make(chan result, writers)
	for i, client := range clients {
		go func() {
			task := serviceTask(i + 1)
			err := client.Call(ctx, "TRY_WRITE", WriteRequest{QueueID: TaskInputQueueID, QueueGeneration: 1, Task: task}, nil)
			results <- result{task, err}
		}()
	}
	accepted := make(map[string]ForwardTask)
	for range clients {
		res := <-results
		if res.err == nil {
			accepted[res.task.TaskID] = res.task
		} else {
			checkQueueCode(t, res.err, CodeQueueFull)
		}
	}
	if len(accepted) != 4 {
		t.Fatalf("concurrent writes occupied %d slots", len(accepted))
	}
	consumer := newServiceTestClient(t, cfg)
	var sub SubscriptionSnapshot
	callService(t, ctx, consumer, "SUBSCRIBE", SubscribeRequest{
		QueueID: TaskInputQueueID, SubscriberID: "consumer", Mode: SubscriptionConsumer, EventMask: []string{EventReadable},
	}, &sub)
	for range 4 {
		var delivery Delivery
		callService(t, ctx, consumer, "RECEIVE", ReceiveRequest{
			QueueID: sub.QueueID, QueueGeneration: sub.QueueGeneration, SubscriptionID: sub.SubscriptionID,
		}, &delivery)
		task := delivery.Task
		if task != accepted[task.TaskID] {
			t.Fatalf("concurrent write was overwritten or duplicated: %+v", task)
		}
		delete(accepted, task.TaskID)
	}
}

// TestQueueLedgerBackpressureReplaysUnadmittedWrite 验证因账本背压暂未受理的写入可重试。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueLedgerBackpressureReplaysUnadmittedWrite(t *testing.T) {
	ctx, cfg, _ := openServiceFixtureConfigured(t, "ledger-client-slots", func(cfg *config.QueueProcessConfig) {
		cfg.Idempotency.MaxClientInstances = 1
		cfg.Idempotency.RequestResultRetentionMS = 800
	})
	occupant := newServiceTestClient(t, cfg)
	events, err := occupant.Connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	callService(t, ctx, occupant, "SUBSCRIBE", SubscribeRequest{
		QueueID: TaskInputQueueID, QueueGeneration: 1, SubscriberID: "ledger-observer",
		Mode: SubscriptionObserver, EventMask: []string{EventRequestLedgerWritable},
	}, nil)
	time.Sleep(300 * time.Millisecond)
	writer := newServiceTestClient(t, cfg)
	task := serviceTask(1)
	request := WriteRequest{QueueID: TaskInputQueueID, QueueGeneration: 1, Task: task}
	blocked := writer.Call(ctx, "TRY_WRITE", request, nil)
	checkQueueCode(t, blocked, CodeRequestLedgerFull)
	var denied *Error
	if !errors.As(blocked, &denied) || denied.RequestID == "" {
		t.Fatalf("missing original request identity: %v", blocked)
	}
	select {
	case event := <-events.Events():
		if event.MessageType != EventRequestLedgerWritable {
			t.Fatalf("ledger notification = %+v", event)
		}
	case <-ctx.Done():
		t.Fatal("ledger release did not wake waiting subscriber")
	}
	var result WriteResult
	callService(t, ctx, writer, "TRY_WRITE", request, &result)

	if !result.Accepted || result.Duplicate {
		t.Fatalf("replayed unadmitted write = %+v", result)
	}
	var snapshot SubscriptionSnapshot
	callService(t, ctx, writer, "SUBSCRIBE", SubscribeRequest{
		QueueID: TaskInputQueueID, SubscriberID: "consumer", Mode: SubscriptionConsumer, EventMask: []string{EventReadable},
	}, &snapshot)
	if snapshot.ReadyCount != 1 {
		t.Fatalf("ledger rejection changed queue contents: %+v", snapshot)
	}
}

// TestQueueSettlingInflightWakesConsumer 验证结算在途任务后消费者被唤醒。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueSettlingInflightWakesConsumer(t *testing.T) {
	ctx, cfg, _ := openServiceFixtureConfigured(t, "settlement-event", func(cfg *config.QueueProcessConfig) {
		cfg.TaskInput.MaxInflight = 1
		cfg.TaskInput.LeaseDurationMS = 5000
	})
	client := newServiceTestClient(t, cfg)
	for i := 1; i <= 2; i++ {
		callService(t, ctx, client, "TRY_WRITE", WriteRequest{QueueID: TaskInputQueueID, QueueGeneration: 1, Task: serviceTask(i)}, nil)
	}
	connection, err := client.Connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var snapshot SubscriptionSnapshot
	callService(t, ctx, client, "SUBSCRIBE", SubscribeRequest{
		QueueID: TaskInputQueueID, SubscriberID: "node", Mode: SubscriptionConsumer, EventMask: []string{EventReadable},
	}, &snapshot)
	eventSequence := func() uint64 {
		t.Helper()
		select {
		case event := <-connection.Events():
			if event.MessageType != EventReadable {
				t.Fatalf("unexpected event = %+v", event)
			}
			return event.EventSequence
		case <-ctx.Done():
			t.Fatal("no READABLE after releasing inflight")
			return 0
		}
	}
	initial := eventSequence()
	var first, second Delivery
	read := ReceiveRequest{QueueID: snapshot.QueueID, QueueGeneration: snapshot.QueueGeneration, SubscriptionID: snapshot.SubscriptionID}
	callService(t, ctx, client, "RECEIVE", read, &first)
	checkQueueCode(t, client.Call(ctx, "RECEIVE", read, nil), CodeInflightLimitReached)
	callService(t, ctx, client, "REJECT", RejectRequest{
		QueueID: snapshot.QueueID, QueueGeneration: snapshot.QueueGeneration, DeliveryID: first.DeliveryID, ReasonCode: "INVALID_TASK",
	}, nil)
	if next := eventSequence(); next <= initial {
		t.Fatalf("settlement notification sequence = %d, initial %d", next, initial)
	}
	callService(t, ctx, client, "RECEIVE", read, &second)
	if second.Task.TaskID == first.Task.TaskID {
		t.Fatalf("rejected task became available again: %+v", second)
	}
}

// TestQueueRejectsOversizedFrameAndKeepsServing 验证超长帧被拒绝且服务可继续响应。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueRejectsOversizedFrameAndKeepsServing(t *testing.T) {
	ctx, cfg, _ := openServiceFixture(t, "frame-limit")
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", cfg.IPC.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(cfg.Message.MaxFrameBytes)+1)
	if _, err := conn.Write(header[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Read(header[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("oversized frame did not close its connection: %v", err)
	}
	client := newServiceTestClient(t, cfg)
	callService(t, ctx, client, "LIST_TASK_OUTPUTS", struct{}{}, nil)
}

// TestSubscriptionSnapshotReconcilesCoalescedEvents 验证订阅快照可补齐合并的事件。
// 参数：t 为测试上下文，用于断言及清理。
func TestSubscriptionSnapshotReconcilesCoalescedEvents(t *testing.T) {
	snapshot := SubscriptionSnapshot{QueueID: TaskInputQueueID, QueueGeneration: 1, EventSequence: 10}
	hint := QueueEvent{
		EventType: EventWritable, QueueID: TaskInputQueueID, QueueGeneration: 1, EventSequence: 13,
		ReadyCount: 3, AvailableBytes: 256, AvailableSlots: 1, Writable: true,
	}
	if !snapshot.ApplyEvent(hint) || snapshot.EventSequence != 13 || snapshot.ReadyCount != 3 ||
		snapshot.AvailableSlots != 1 || snapshot.AvailableBytes != 256 || !snapshot.Writable {
		t.Fatalf("newer capacity hint did not reconcile skipped events: %+v", snapshot)
	}
	hint.Writable = false
	if snapshot.ApplyEvent(hint) || !snapshot.Writable {
		t.Fatalf("duplicate sequence overwrote state: %+v", snapshot)
	}
	hint.QueueGeneration++
	hint.EventSequence++
	if snapshot.ApplyEvent(hint) || !snapshot.Writable {
		t.Fatalf("different generation overwrote state: %+v", snapshot)
	}
}
