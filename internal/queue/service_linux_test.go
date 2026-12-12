package queue

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	"triggerEngine/internal/config"
	"triggerEngine/internal/ipc"
)

// TestQueueServiceTransfersAndReplaysOverUnixSocket 验证真实 Unix 套接字上的转移和请求重放。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueServiceTransfersAndReplaysOverUnixSocket(t *testing.T) {
	cfg := testStorageConfig(t, "service")
	cfg.TaskInput.MaxInflight, cfg.TaskInput.LeaseDurationMS = 1, 10_000
	cfg.TaskOutput.CapacitySlotsPerProcess, cfg.TaskOutput.MaxInflightPerProcess, cfg.TaskOutput.LeaseDurationMS = 1, 1, 10_000
	cfg.Message.MaxFrameBytes = 4096
	cfg.TransferJournal.CapacityRecords = 1
	cfg.Idempotency = config.IdempotencyConfig{
		MaxClientInstances: 4, RequestResultCacheEntriesPerClient: 8, MaxOutstandingRequestsPerClient: 2,
		MaxRequestSequenceWindow: 4, RequestResultRetentionMS: 60_000,
	}
	storage, err := openQueueStorage(cfg, controlIdentity{}, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	socket := filepath.Join(t.TempDir(), "queue.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- serveQueue(ctx, listener, storage) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	connect := func() (*ipc.Conn, *ipc.RequestIdentity) {
		t.Helper()
		conn, err := ipc.DialUnix(ctx, socket, ipc.QueueProtocol, uint32(cfg.Message.MaxFrameBytes))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		identity, err := ipc.NewRequestIdentity(ipc.QueueProtocol)
		if err != nil {
			t.Fatal(err)
		}
		return conn, identity
	}
	call := func(conn *ipc.Conn, identity *ipc.RequestIdentity, name string, req, result any) ipc.QueueRequestEnvelope {
		t.Helper()
		envelope, err := identity.NewQueueRequest(name, req)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.CallQueue(ctx, envelope, result); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return envelope
	}
	node, nodeID := connect()
	local, localID := connect()
	var source, target SubscriptionSnapshot
	call(node, nodeID, "SUBSCRIBE", SubscribeRequest{
		QueueID: TaskInputQueueID, SubscriberID: "node", Mode: SubscriptionConsumer, EventMask: []string{EventReadable, EventJournalWritable},
	}, &source)
	var registry RegistrySnapshot
	call(node, nodeID, "SUBSCRIBE_REGISTRY_EVENTS", RegistrySubscribeRequest{
		SubscriberID: "node", WatcherRole: "NODE_TASK_WATCHER",
	}, &registry)
	if registry.SubscriptionID == "" || source.QueueGeneration == 0 {
		t.Fatalf("missing registry or consumer snapshot: %+v, %+v", registry, source)
	}
	identity := storage.descriptor(registryRecord{}, "")
	var out QueueDescriptor
	call(node, nodeID, "CREATE_TASK_OUTPUT", CreateTaskOutputRequest{
		ProcessID: "local-target", PID: 11, StartTicks: 21, NodeBootID: identity.NodeBootID, ConfigDigest: identity.ConfigDigest,
	}, &out)
	t.Cleanup(func() {
		// The service has stopped by the time the test cleanup runs.
		if err := unlinkIfPresent(outputSHMName(cfg.Instance.ControlSHMName, out.OwnerProcessID)); err != nil {
			t.Error(err)
		}
	})
	call(local, localID, "SUBSCRIBE", SubscribeRequest{
		QueueID: out.QueueID, QueueGeneration: out.QueueGeneration,
		SubscriberID: "local", Mode: SubscriptionConsumer, EventMask: []string{EventReadable},
	}, &target)
	task := ForwardTask{
		TaskID: "epoch:1", SourceProcessID: "source", AppName: "app", FuncName: "fn",
		SOName: "fn.so", DataAddr: "mock://跨进程数据/1", SessionID: "session",
	}
	var written WriteResult
	write := call(local, localID, "TRY_WRITE", WriteRequest{
		QueueID: TaskInputQueueID, QueueGeneration: source.QueueGeneration, Task: task,
	}, &written)
	var replay WriteResult
	if err := local.CallQueue(ctx, write, &replay); err != nil || replay != written || replay.Duplicate {
		t.Fatalf("TryWrite response replay = %+v, %v", replay, err)
	}
	var delivery, received Delivery
	call(node, nodeID, "RECEIVE", ReceiveRequest{
		QueueID: TaskInputQueueID, QueueGeneration: source.QueueGeneration, SubscriptionID: source.SubscriptionID,
	}, &delivery)
	var transferred TransferResult
	call(node, nodeID, "TRANSFER", TransferRequest{
		SourceQueueID: TaskInputQueueID, SourceQueueGeneration: source.QueueGeneration, SourceDeliveryID: delivery.DeliveryID,
		TargetQueueID: out.QueueID, TargetQueueGeneration: out.QueueGeneration, TargetProcessID: out.OwnerProcessID,
	}, &transferred)
	if transferred.Status != TransferCommitted {
		t.Fatalf("transfer = %+v", transferred)
	}
	call(local, localID, "RECEIVE", ReceiveRequest{
		QueueID: out.QueueID, QueueGeneration: out.QueueGeneration, SubscriptionID: target.SubscriptionID,
	}, &received)
	task.TargetProcessID = out.OwnerProcessID
	if received.Task != task {
		t.Fatalf("target delivery = %+v, want %+v", received.Task, task)
	}
	var settled SettlementResult
	ack := AckRequest{QueueID: out.QueueID, QueueGeneration: out.QueueGeneration, DeliveryID: received.DeliveryID}
	call(local, localID, "ACK", ack, &settled)
	call(local, localID, "ACK", ack, &settled)
	if settled.FinalState != "ACKED" || !settled.Duplicate {
		t.Fatalf("repeated settlement after reclamation = %+v", settled)
	}
	bad, err := nodeID.NewQueueRequest("ACK", AckRequest{
		QueueID: TaskInputQueueID, QueueGeneration: source.QueueGeneration, DeliveryID: delivery.DeliveryID,
	})
	if err != nil {
		t.Fatal(err)
	}
	var remote *ipc.RemoteError
	if err := node.CallQueue(ctx, bad, nil); !errors.As(err, &remote) || remote.Code != CodeTransferRequired {
		t.Fatalf("Task Input ACK = %v", err)
	}
	call(node, nodeID, "UNSUBSCRIBE_REGISTRY_EVENTS", RegistryUnsubscribeRequest{SubscriptionID: registry.SubscriptionID}, nil)
}
