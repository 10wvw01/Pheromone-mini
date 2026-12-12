package queue

import (
	"errors"
	"fmt"
	"os"
	"testing"
)

// TestRegistryPersistsAndValidatesMappings 验证注册表持久化及其映射校验。
// 参数：t 为测试上下文，用于断言及清理。
func TestRegistryPersistsAndValidatesMappings(t *testing.T) {
	name := fmt.Sprintf("/pheromone-registry-test-%d", os.Getpid())
	const size = registryRecordSize * 2
	control, err := mapSharedMemory(name, size, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := unlinkSharedMemory(name); err != nil {
			t.Error(err)
		}
	})
	defer control.close()
	registry, err := openRegistryMemory(control.data)
	if err != nil {
		t.Fatal(err)
	}
	input := registryRecord{shmName: "/qp_test_input", generation: 1, capacity: 4, kind: QueueTypeTaskInput}
	output := registryRecord{
		processID: "boot-314-29", shmName: "/qp_test_output",
		pid: 314, startTicks: 29, generation: 2, capacity: 8, kind: QueueTypeTaskOutput,
	}
	for _, entry := range []registryRecord{input, output, output} {
		if err := registry.add(entry); err != nil {
			t.Fatal(err)
		}
	}
	conflicting := output
	conflicting.generation++
	var rpcErr *Error
	if err := registry.add(conflicting); !errors.As(err, &rpcErr) || rpcErr.Code != CodeProcessIDConflict {
		t.Fatalf("conflicting generation = %v", err)
	}
	if err := control.close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := mapSharedMemory(name, size, false)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.close()
	registry, err = openRegistryMemory(recovered.data)
	if err != nil {
		t.Fatal(err)
	}
	records, err := registry.read()
	if err != nil || len(records) != 2 || records[input.queueID()] != input || records[output.queueID()] != output {
		t.Fatalf("incorrect recovered registry: %+v, %v", records, err)
	}
	recovered.data[registryRecordSize+8] ^= 1
	if _, err := openRegistryMemory(recovered.data); !errors.As(err, &rpcErr) || rpcErr.Code != CodeQueueRecoveryFailed {
		t.Fatalf("corrupted registry = %v", err)
	}
}
