package queue

import (
	"errors"
	"hash/crc32"
	"testing"

	"triggerEngine/internal/ipc"
)

// TestTransferStorageRecovery 验证转移中断后的存储恢复。
// 参数：t 为测试上下文，用于断言及清理。
func TestTransferStorageRecovery(t *testing.T) {
	cases := []struct {
		name   string
		cut    uint32
		retire bool
		abort  bool
	}{
		{name: "prepared", cut: journalPrepared},
		{name: "staged", cut: journalDestStaged},
		{name: "committed", cut: journalCommitted},
		{name: "source-acked", cut: journalSourceAcked},
		{name: "published", cut: journalPublished},
		{name: "target-retiring-before-commit", cut: journalPrepared, retire: true, abort: true},
		{name: "target-retiring-after-commit", cut: journalCommitted, retire: true},
	}
	for _, format := range []struct {
		name        string
		binaryTasks bool
	}{
		{name: "json"},
		{name: "binary", binaryTasks: true},
	} {
		t.Run(format.name, func(t *testing.T) {
			for _, test := range cases {
				t.Run(test.name, func(t *testing.T) {
					cfg := testStorageConfig(t, "transfer-"+test.name)
					cfg.TransferJournal.CapacityRecords = 1
					cfg.TaskOutput.CapacitySlotsPerProcess = 1
					storage, err := openQueueStorageFormat(cfg, controlIdentity{}, 2, nil, format.binaryTasks)
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = storage.close() }()
					deployment := storage.descriptor(registryRecord{}, "")
					output, err := storage.createTaskOutput(CreateTaskOutputRequest{
						ProcessID: "target", PID: 11, StartTicks: 21, NodeBootID: deployment.NodeBootID, ConfigDigest: deployment.ConfigDigest,
					})
					if err != nil {
						t.Fatal(err)
					}
					records, err := storage.registry.read()
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						if err := unlinkIfPresent(records[output.QueueID].shmName); err != nil {
							t.Error(err)
						}
					})
					req := WriteRequest{QueueID: TaskInputQueueID, QueueGeneration: 1, Task: ForwardTask{
						TaskID: "epoch:1", AppName: "app", FuncName: "fn", SOName: "lib.so",
						SourceProcessID: "source", SessionID: "session", DataAddr: "mock://不透明/1",
					}}
					if _, err := storage.tryWriteInput(req); err != nil {
						t.Fatal(err)
					}
					now, err := ipc.MonotonicNowNS()
					if err != nil {
						t.Fatal(err)
					}
					delivery, err := storage.input.receive(TaskInputQueueID, "node", now, 60_000, 1)
					if err != nil {
						t.Fatal(err)
					}
					transfer := TransferRequest{
						SourceQueueID: TaskInputQueueID, SourceQueueGeneration: 1, SourceDeliveryID: delivery.DeliveryID,
						TargetQueueID: output.QueueID, TargetQueueGeneration: output.QueueGeneration, TargetProcessID: "target",
					}
					if _, err := storage.transfer(transfer, "node", false, now); err == nil {
						t.Fatal("transfer admitted an unsubscribed target")
					}
					lane := storage.outputs[output.QueueID]
					source, err := storage.input.deliverySlot(delivery.DeliveryID)
					if err != nil {
						t.Fatal(err)
					}
					taskID, payload, err := storage.input.transferPayload(source, "target")
					if err != nil {
						t.Fatal(err)
					}
					row := storage.journal.data[:journalRecordSize]
					if test.cut == journalPublished {
						result, err := storage.transfer(transfer, "node", true, now)
						if err != nil || result.Status != TransferCommitted {
							t.Fatalf("transfer = %+v, %v", result, err)
						}
					} else {
						writeTransferRecord(row, transferRecord{
							sourceDeliveryID: delivery.DeliveryID, targetProcessID: "target", targetGeneration: output.QueueGeneration,
							targetSequence: 1, targetIndex: 0,
							targetPayloadLength: uint32(len(payload)), targetPayloadChecksum: crc32.Checksum(payload, controlChecksumTable),
						})
						if test.cut >= journalDestStaged {
							if err := lane.stageSlot(0, 1, taskID, payload); err != nil {
								t.Fatal(err)
							}
						}
						if test.cut == journalSourceAcked {
							commitSettlement(source, SlotAcked, "")
						}
						storeState(row, test.cut)
					}
					if test.retire {
						if _, err := storage.beginOutputRetirement(RetireTaskOutputRequest{
							QueueID: output.QueueID, ProcessID: "target", QueueGeneration: output.QueueGeneration, ReasonCode: "TARGET_PROCESS_EXITED",
						}); err != nil {
							t.Fatal(err)
						}
					}
					if err := storage.close(); err != nil {
						t.Fatal(err)
					}
					if format.binaryTasks {
						legacy, legacyErr := openQueueStorage(cfg, controlIdentity{}, 2)
						if legacy != nil {
							_ = legacy.close()
						}
						if !IsCode(legacyErr, CodeQueueRecoveryFailed) {
							t.Fatalf("legacy deployment must refuse draft binary layout: %v", legacyErr)
						}
					}
					reopened, err := openQueueStorageFormat(cfg, controlIdentity{}, 2, nil, format.binaryTasks)
					if err != nil {
						t.Fatal(err)
					}
					storage = reopened

					want := TransferCommitted
					if test.abort {
						want = TransferAborted
					}
					got, err := storage.transfer(transfer, "node-restarted", false, now)
					if err != nil || got.Status != want || got.TaskID != req.Task.TaskID {
						t.Fatalf("replayed recovery = %+v, %v, want %s", got, err, want)
					}
					conflict := transfer
					conflict.TargetProcessID = "different"
					conflict.TargetQueueID = outputQueuePrefix + conflict.TargetProcessID
					var qerr *Error
					if _, err := storage.transfer(conflict, "node-restarted", true, now); !errors.As(err, &qerr) || qerr.Code != CodeTransferIDConflict {
						t.Fatalf("target change after PREPARED = %v", err)
					}
					lane = storage.outputs[output.QueueID]
					if test.retire {
						if lane != nil || storage.outputState(records[output.QueueID]) != QueueStateRetired {
							t.Fatal("recovery did not finish target retirement")
						}
						return
					}
					received, err := lane.receive(output.QueueID, "local", now, 60_000, 1)
					expected := req.Task
					expected.TargetProcessID = "target"
					if err != nil || received.Task != expected {
						t.Fatalf("recovered target delivery = %+v, %v", received, err)
					}
				})
			}
		})
	}
}
