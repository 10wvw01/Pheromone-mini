package queue

import (
	"errors"
	"testing"

	"triggerEngine/internal/ipc"
)

// TestDeliveryStorageLeaseAndSettlement 验证租约领取、续租和结算。
// 参数：t 为测试上下文，用于断言及清理。
func TestDeliveryStorageLeaseAndSettlement(t *testing.T) {
	cfg := testStorageConfig(t, "delivery")
	cfg.TaskOutput.CapacitySlotsPerProcess = 2
	storage, err := openQueueStorage(cfg, controlIdentity{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.close()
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
	lane := storage.outputs[output.QueueID]
	// Physical slot order differs from logical FIFO order.
	for index, taskID := range []string{"epoch:2", "epoch:1"} {
		if err := lane.stageSlot(uint32(index), uint64(2-index), taskID, []byte(`{"task_id":"`+taskID+`"}`)); err != nil {
			t.Fatal(err)
		}
		if err := lane.publishSlot(uint32(index)); err != nil {
			t.Fatal(err)
		}
	}
	assertCode := func(err error, code string) {
		t.Helper()
		var qerr *Error
		if !errors.As(err, &qerr) || qerr.Code != code {
			t.Fatalf("error = %v, want %s", err, code)
		}
	}
	now, err := ipc.MonotonicNowNS()
	if err != nil {
		t.Fatal(err)
	}
	const duration = 100
	first, err := lane.receive(output.QueueID, "consumer-1", now, duration, 1)
	if err != nil || first.Task.TaskID != "epoch:1" || first.Attempt != 1 {
		t.Fatalf("first delivery = %+v, %v", first, err)
	}
	_, err = lane.receive(output.QueueID, "consumer-1", now, duration, 1)
	assertCode(err, CodeInflightLimitReached)
	_, err = lane.renewLease(first.DeliveryID, "consumer-2", now, duration)
	assertCode(err, CodeSubscriptionRequired)
	now += 50_000_000
	renewed, err := lane.renewLease(first.DeliveryID, "consumer-1", now, duration)
	if err != nil || renewed.LeaseVersion != 2 {
		t.Fatalf("renewal = %+v, %v", renewed, err)
	}
	now += 100_000_000
	_, err = lane.renewLease(first.DeliveryID, "consumer-1", now, duration)
	assertCode(err, CodeLeaseExpired)
	second, err := lane.receive(output.QueueID, "consumer-2", now, duration, 1)
	if err != nil || second.DeliveryID == first.DeliveryID || second.Task.TaskID != first.Task.TaskID || second.Attempt != 2 {
		t.Fatalf("redelivery = %+v, %v", second, err)
	}
	_, err = lane.settle(output.QueueID, first.DeliveryID, "consumer-2", now, "")
	assertCode(err, CodeDeliveryNotFound)
	_, err = storage.input.settle(TaskInputQueueID, second.DeliveryID, "consumer-2", now, "")
	assertCode(err, CodeTransferRequired)
	result, err := lane.settle(output.QueueID, second.DeliveryID, "consumer-2", now, "POOL_NO_CAPACITY")
	if err != nil || result.FinalState != "REJECTED" || result.Duplicate {
		t.Fatalf("reject = %+v, %v", result, err)
	}
	result, err = lane.settle(output.QueueID, second.DeliveryID, "consumer-2", now, "POOL_NO_CAPACITY")
	if err != nil || !result.Duplicate {
		t.Fatalf("replay reject = %+v, %v", result, err)
	}
	_, err = lane.settle(output.QueueID, second.DeliveryID, "consumer-2", now, "")
	assertCode(err, CodeDeliveryStateConflict)
	next, err := lane.receive(output.QueueID, "consumer-2", now, duration, 1)
	if err != nil || next.Task.TaskID != "epoch:2" {
		t.Fatalf("next delivery = %+v, %v", next, err)
	}
	result, err = lane.settle(output.QueueID, next.DeliveryID, "consumer-2", now, "")
	if err != nil || result.FinalState != "ACKED" {
		t.Fatalf("ack = %+v, %v", result, err)
	}
}
