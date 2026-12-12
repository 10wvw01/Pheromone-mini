package queue

import (
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"triggerEngine/internal/config"
	"triggerEngine/internal/process"
)

// TestOutputLifecycleRecovery 验证输出 lane 生命周期和恢复。
// 参数：t 为测试上下文，用于断言及清理。
func TestOutputLifecycleRecovery(t *testing.T) {
	cfg := testStorageConfig(t, "output-lifecycle")
	cfg.TaskOutput.CapacitySlotsPerProcess = 2
	identity := controlIdentity{bootID: [16]byte{1}, configDigest: [32]byte{2}}
	storage, err := openQueueStorage(cfg, identity, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = storage.close() }()

	desc := storage.descriptor(registryRecord{}, "")
	req := CreateTaskOutputRequest{
		ProcessID: "boot-15-21", PID: 15, StartTicks: 21, NodeBootID: desc.NodeBootID, ConfigDigest: desc.ConfigDigest,
	}
	desc, err = storage.createTaskOutput(req)
	if err != nil || desc.QueueState != QueueStateActive || desc.QueueGeneration == 0 {
		t.Fatalf("create Task Output = %+v, %v", desc, err)
	}
	records, err := storage.registry.read()
	if err != nil {
		t.Fatal(err)
	}
	entry := records[desc.QueueID]
	t.Cleanup(func() {
		for _, name := range []string{entry.shmName, entry.shmName + "_creating"} {
			if err := unlinkIfPresent(name); err != nil {
				t.Error(err)
			}
		}
	})

	reopen := func() {
		t.Helper()
		if err := storage.close(); err != nil {
			t.Fatal(err)
		}
		next, err := openQueueStorage(cfg, identity, 3)
		if err != nil {
			t.Fatal(err)
		}
		storage = next
	}
	// Reproduce the cut after registering creation intent and allocating
	// an incomplete staging object, before linking a valid SHM lane.
	if err := unlinkSharedMemory(entry.shmName); err != nil {
		t.Fatal(err)
	}
	stagePath, err := sharedMemoryPath(entry.shmName + "_creating")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stagePath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	storeState(storage.registry.row(entry), registryCreating)
	reopen()
	if got, err := storage.createTaskOutput(req); err != nil || got != desc {
		t.Fatalf("replay interrupted creation = %+v, %v", got, err)
	}
	conflict := req
	conflict.StartTicks++
	var qerr *Error
	if _, err := storage.createTaskOutput(conflict); !errors.As(err, &qerr) || qerr.Code != CodeProcessIDConflict {
		t.Fatalf("create conflicting identity = %v", err)
	}

	retire := RetireTaskOutputRequest{ProcessID: req.ProcessID, QueueID: desc.QueueID, QueueGeneration: desc.QueueGeneration, ReasonCode: "TARGET_PROCESS_EXITED"}
	if _, err := storage.beginOutputRetirement(retire); err != nil {
		t.Fatal(err)
	}
	// Reproduce the cut after settlement, before unlinking the retired lane.
	lane := storage.outputs[desc.QueueID]
	if err := lane.stageSlot(0, 1, "epoch:1", []byte("task")); err != nil {
		t.Fatal(err)
	}
	if err := lane.publishSlot(0); err != nil {
		t.Fatal(err)
	}
	if err := storage.finishOutputRetirement(entry); err == nil {
		t.Fatal("retirement unlinked a lane with an unsettled task")
	}
	slot, _ := lane.slot(0)
	storeState(slot, SlotRejected)
	storeState(lane.data[laneStateOffset:], laneRetired)
	storeState(storage.registry.row(entry), registryUnlinking)
	reopen()
	path, err := sharedMemoryPath(entry.shmName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired object still present = %v", err)
	}
	recovered, err := storage.beginOutputRetirement(retire)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.finishOutputRetirement(recovered); err != nil {
		t.Fatal(err)
	}
	desc.QueueState = QueueStateRetired
	if got, err := storage.createTaskOutput(req); err != nil || got != desc {
		t.Fatalf("retired identity was not preserved = %+v, %v", got, err)
	}
	outputs, err := storage.listTaskOutputs()
	if err != nil || len(outputs) != 1 || outputs[0] != desc {
		t.Fatalf("retired registry snapshot = %+v, %v", outputs, err)
	}
}

// TestRetiredRegistryReusesCapacityWithoutReusingGeneration 验证退役记录回收容量且代际标识不会复用。
// 参数：t 为测试上下文，用于断言及清理。
func TestRetiredRegistryReusesCapacityWithoutReusingGeneration(t *testing.T) {
	cfg := testStorageConfig(t, "output-recycle")
	cfg.TaskOutput.CapacitySlotsPerProcess = 1
	cfg.Message.MaxFrameBytes = 4096
	cfg.Idempotency = config.IdempotencyConfig{
		MaxClientInstances: 1, RequestResultCacheEntriesPerClient: 2, RequestResultRetentionMS: 20,
		MaxOutstandingRequestsPerClient: 1, MaxRequestSequenceWindow: 2,
	}
	identity := controlIdentity{}
	storage, err := openQueueStorageChecked(cfg, identity, 2, process.Check)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = storage.close() })
	checkIdentity := func(pid int) CreateTaskOutputRequest {
		t.Helper()
		ticks, err := process.StartTicks(pid)
		if err != nil {
			t.Fatal(err)
		}
		identity := storage.descriptor(registryRecord{}, "")
		req := CreateTaskOutputRequest{PID: pid, StartTicks: ticks,
			NodeBootID: identity.NodeBootID, ConfigDigest: identity.ConfigDigest,
			ProcessID: process.ID(identity.NodeBootID, pid, ticks)}
		t.Cleanup(func() { _ = unlinkIfPresent(outputSHMName(cfg.Instance.ControlSHMName, req.ProcessID)) })
		return req
	}
	child := exec.CommandContext(t.Context(), "sleep", "60")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	})
	first := checkIdentity(child.Process.Pid)
	created, err := storage.createTaskOutput(first)
	if err != nil {
		t.Fatal(err)
	}
	retire := RetireTaskOutputRequest{
		ProcessID: first.ProcessID, QueueID: created.QueueID, QueueGeneration: created.QueueGeneration, ReasonCode: "TARGET_PROCESS_EXITED",
	}
	if _, err := storage.retireTaskOutput(retire); err != nil {
		t.Fatal(err)
	}
	// The legitimate owner remains alive. Retention alone must not make it possible to reuse its identity.
	second := checkIdentity(os.Getpid())
	time.Sleep(25 * time.Millisecond)
	if _, err := storage.createTaskOutput(second); !IsCode(err, CodeQueueFull) {
		t.Fatalf("recycled a tombstone while the old owner was alive: %v", err)
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	if err := storage.close(); err != nil {
		t.Fatal(err)
	}
	storage, err = openQueueStorageChecked(cfg, identity, 2, process.Check)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := storage.createTaskOutput(second)
	if err != nil || replacement.QueueGeneration <= created.QueueGeneration {
		t.Fatalf("replacement = %+v, %v", replacement, err)
	}
	if _, err := storage.createTaskOutput(first); !IsCode(err, CodeProcessIDConflict) {
		t.Fatalf("accepted a retired ProcessID after tombstone reclamation: %v", err)
	}
}
