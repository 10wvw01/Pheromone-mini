package queue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"triggerEngine/internal/config"
)

// testStorageConfig 构造共享存储测试配置。
// 参数：t 为测试上下文，用于断言及清理；suffix 为该操作生成或使用的文本。
// 返回：config.QueueProcessConfig 值。
func testStorageConfig(t *testing.T, suffix string) config.QueueProcessConfig {
	t.Helper()
	name := fmt.Sprintf("/pheromone-storage-%d-%s", os.Getpid(), suffix)
	t.Cleanup(func() {
		for _, object := range []string{name + "_control", name + "_task_input"} {
			if err := unlinkSharedMemory(object); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Error(err)
			}
		}
	})
	return config.QueueProcessConfig{
		Instance: config.QueueInstanceConfig{
			LockPath: filepath.Join(t.TempDir(), "queue.lock"), ControlSHMName: name + "_control", ABIVersion: controlABIVersion,
		},
		TaskInput: config.QueueLaneConfig{CapacitySlots: 2},
		Message:   config.QueueMessageConfig{MaxPayloadBytes: 256},
	}
}

// TestQueueStorageReopensRegisteredInput 验证重启后能打开已注册输入。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueStorageReopensRegisteredInput(t *testing.T) {
	cfg := testStorageConfig(t, "reopen")
	identity := controlIdentity{bootID: [16]byte{1}, configDigest: [32]byte{2}}
	storage, err := openQueueStorage(cfg, identity, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.close()
	payload := []byte(`{"data_addr":"mock://batch/9"}`)
	if err := storage.input.stageSlot(0, 1, "epoch:1", payload); err != nil {
		t.Fatal(err)
	}
	if err := storage.input.publishSlot(0); err != nil {
		t.Fatal(err)
	}
	if err := storage.close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openQueueStorage(cfg, identity, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.close()
	row, err := reopened.input.slot(0)
	if err != nil {
		t.Fatal(err)
	}
	id, got, err := checkSlotPayload(row)
	if err != nil || id != "epoch:1" || !bytes.Equal(got, payload) || loadState(row) != SlotReady {
		t.Fatalf("reopened slot = %q %q, %v", id, got, err)
	}
	row[slotHeaderSize] ^= 1
	if err := reopened.close(); err != nil {
		t.Fatal(err)
	}
	storage, err = openQueueStorage(cfg, identity, 3)
	if storage != nil {
		_ = storage.close()
	}
	var recovery *Error
	if !errors.As(err, &recovery) || recovery.Code != CodeQueueRecoveryFailed {
		t.Fatalf("reopen corrupted input = %v", err)
	}
}

// TestQueueStorageCompletesInterruptedInputPublication 验证恢复可完成中断的输入发布。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueStorageCompletesInterruptedInputPublication(t *testing.T) {
	cfg := testStorageConfig(t, "init")
	identity := controlIdentity{bootID: [16]byte{1}, configDigest: [32]byte{2}}
	identity.layoutDigest = storageLayoutDigest(cfg, 1)
	instance, err := openQueueInstance(cfg.Instance, identity, controlHeaderSize+registryRecordSize)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.close()
	layout, entry, err := taskInputStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	input, err := openLaneMemory(entry.shmName, layout, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := input.close(); err != nil {
		t.Fatal(err)
	}
	storeState(instance.control.data[controlHeaderSize:], registryWriting)
	if err := instance.close(); err != nil {
		t.Fatal(err)
	}
	storage, err := openQueueStorage(cfg, identity, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.close()
	records, err := storage.registry.read()
	if err != nil || len(records) != 1 || records[TaskInputQueueID] != entry {
		t.Fatalf("input publication = %+v, %v", records, err)
	}
	if err := storage.close(); err != nil {
		t.Fatal(err)
	}
	if err := unlinkSharedMemory(entry.shmName); err != nil {
		t.Fatal(err)
	}
	recovered, err := openQueueStorage(cfg, identity, 1)
	if recovered != nil {
		_ = recovered.close()
	}
	var recovery *Error
	if !errors.As(err, &recovery) || recovery.Code != CodeQueueRecoveryFailed {
		t.Fatalf("recreated missing registered input: %v", err)
	}
}

// TestQueueStorageReopensRegisteredOutput 验证重启后能打开已注册输出。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueStorageReopensRegisteredOutput(t *testing.T) {
	cfg := testStorageConfig(t, "output")
	cfg.TaskOutput.CapacitySlotsPerProcess = 3
	identity := controlIdentity{bootID: [16]byte{1}, configDigest: [32]byte{2}}
	entry := registryRecord{
		processID: "boot-11-21", pid: 11, startTicks: 21,
		shmName:    fmt.Sprintf("/pheromone-storage-%d-output-lane", os.Getpid()),
		generation: 4, capacity: 3, kind: QueueTypeTaskOutput,
	}
	t.Cleanup(func() {
		if err := unlinkSharedMemory(entry.shmName); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Error(err)
		}
	})
	storage, err := openQueueStorage(cfg, identity, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.close()
	lane, err := openLaneMemory(entry.shmName, laneLayout{
		generation: entry.generation, capacity: entry.capacity,
		payload: uint32(cfg.Message.MaxPayloadBytes), kind: entry.kind,
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	defer lane.close()
	if err := storage.registry.add(entry); err != nil {
		t.Fatal(err)
	}
	if err := lane.stageSlot(0, 1, "epoch:2", []byte(`{"data_addr":"mock://batch/10"}`)); err != nil {
		t.Fatal(err)
	}
	if err := lane.publishSlot(0); err != nil {
		t.Fatal(err)
	}
	if err := lane.close(); err != nil {
		t.Fatal(err)
	}
	if err := storage.close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openQueueStorage(cfg, identity, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.close()
	recovered := reopened.outputs[entry.queueID()]
	if recovered == nil {
		t.Fatal("no mapping for registered Task Output")
	}
	slot, err := recovered.slot(0)
	if err != nil {
		t.Fatal(err)
	}
	id, _, err := checkSlotPayload(slot)
	if err != nil || id != "epoch:2" {
		t.Fatalf("Task Output payload = %q, %v", id, err)
	}
	if err := reopened.close(); err != nil {
		t.Fatal(err)
	}
	cfg.TaskOutput.CapacitySlotsPerProcess++
	wrong, err := openQueueStorage(cfg, identity, 2)
	if wrong != nil {
		_ = wrong.close()
	}
	var recovery *Error
	if !errors.As(err, &recovery) || recovery.Code != CodeQueueRecoveryFailed {
		t.Fatalf("changed output capacity = %v", err)
	}
}

// TestQueueRecoveryDiscardsOrphanWritingSlot 验证恢复会丢弃孤立的写入中槽位。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueRecoveryDiscardsOrphanWritingSlot(t *testing.T) {
	cfg := testStorageConfig(t, "orphan")
	storage, err := openQueueStorage(cfg, controlIdentity{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.close()
	if err := storage.input.stageSlot(0, 1, "epoch:1", []byte("unpublished")); err != nil {
		t.Fatal(err)
	}
	row, _ := storage.input.slot(0)
	row[slotHeaderSize] ^= 1
	if err := storage.close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openQueueStorage(cfg, controlIdentity{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.close()
	row, _ = reopened.input.slot(0)
	if state := loadState(row); state != SlotFree {
		t.Fatalf("corrupt unpublished slot state = %d", state)
	}
}

// TestQueueRecoveryRejectsOldABIAndChangedPolicy 验证恢复会拒绝旧 ABI 或不兼容策略。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueRecoveryRejectsOldABIAndChangedPolicy(t *testing.T) {
	cfg := testStorageConfig(t, "old-abi")
	cfg.TaskInput.LeaseDurationMS = 1000
	identity := controlIdentity{}
	storage, err := openQueueStorage(cfg, identity, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.close(); err != nil {
		t.Fatal(err)
	}
	changed := cfg
	changed.TaskInput.LeaseDurationMS++
	if _, err := openQueueStorage(changed, identity, 1); !IsCode(err, CodeQueueRecoveryFailed) {
		t.Fatalf("different storage policy accepted without size change: %v", err)
	}
	storage, err = openQueueStorage(cfg, identity, 1)
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(storage.instance.control.data[8:12], 1)
	if err := storage.close(); err != nil {
		t.Fatal(err)
	}
	if _, err := openQueueStorage(cfg, identity, 1); !IsCode(err, CodeQueueRecoveryFailed) {
		t.Fatalf("v1 Control SHM accepted: %v", err)
	}
	path, err := sharedMemoryPath(cfg.Instance.ControlSHMName)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || len(raw) < controlHeaderSize || binary.LittleEndian.Uint32(raw[8:12]) != 1 {
		t.Fatalf("incompatible Control SHM was overwritten: %v", err)
	}
}
