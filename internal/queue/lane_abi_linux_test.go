package queue

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"
)

// TestLaneMappingStagesThenPublishesChecksummedPayload 验证 lane 先暂存再发布带校验和的载荷。
// 参数：t 为测试上下文，用于断言及清理。
func TestLaneMappingStagesThenPublishesChecksummedPayload(t *testing.T) {
	name := fmt.Sprintf("/pheromone-lane-test-%d", os.Getpid())
	layout := laneLayout{generation: 3, capacity: 2, payload: 129, kind: QueueTypeTaskInput}
	lane, err := openLaneMemory(name, layout, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := unlinkSharedMemory(name); err != nil {
			t.Error(err)
		}
	})
	defer lane.close()
	payload := []byte(`{"data_addr":"mock://data/批次-42"}`)
	if err := lane.stageSlot(1, 4, "epoch:1", payload); err != nil {
		t.Fatal(err)
	}
	slot, err := lane.slot(1)
	if err != nil {
		t.Fatal(err)
	}
	if got := loadState(slot); got != SlotWriting {
		t.Fatalf("state after stage = %d, want WRITING", got)
	}
	if err := lane.publishSlot(1); err != nil {
		t.Fatal(err)
	}
	if err := lane.close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := openLaneMemory(name, layout, false)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.close()
	slot, err = recovered.slot(1)
	if err != nil {
		t.Fatal(err)
	}
	if got := loadState(slot); got != SlotReady {
		t.Fatalf("state after reopen = %d, want READY", got)
	}
	taskID, got, err := checkSlotPayload(slot)
	if err != nil || taskID != "epoch:1" || !bytes.Equal(got, payload) {
		t.Fatalf("recovered identity/payload = %q/%s, %v", taskID, got, err)
	}
	slot[slotHeaderSize] ^= 1
	var recoveryErr *Error
	if _, _, err := checkSlotPayload(slot); !errors.As(err, &recoveryErr) || recoveryErr.Code != CodeQueueRecoveryFailed {
		t.Fatalf("corruption error = %v", err)
	}
	if _, err := recovered.slot(layout.capacity); err == nil {
		t.Fatal("accepted out-of-bounds slot")
	}
	layout.generation++
	_, err = openLaneMemory(name, layout, false)
	if !errors.As(err, &recoveryErr) || recoveryErr.Code != CodeQueueRecoveryFailed {
		t.Fatalf("generation error = %v", err)
	}
}
