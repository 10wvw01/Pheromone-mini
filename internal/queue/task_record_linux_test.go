//go:build linux

package queue

import (
	"bytes"
	"crypto/rand"
	"os"
	"strings"
	"testing"
)

// TestTaskRecordRoundTrip 校验两种任务记录、物理槽位发布及解码后的数据所有权。
func TestTaskRecordRoundTrip(t *testing.T) {
	source := ForwardTask{
		TaskID: "epoch:1", SourceProcessID: "source", AppName: "应用",
		FuncName: "B", SOName: "b.so", DataAddr: "shm://v1/标识", SessionID: "session",
	}
	for _, target := range []string{"", "target"} {
		name := "source"
		kind := uint32(QueueTypeTaskInput)
		if target != "" {
			name = "target"
			kind = QueueTypeTaskOutput
		}
		t.Run(name, func(t *testing.T) {
			task := source
			task.TargetProcessID = target
			layout := laneLayout{generation: 1, capacity: 1, payload: 128, kind: kind, binaryTasks: true}
			shmName := "/pheromone-record-" + rand.Text()
			lane, err := openLaneMemory(shmName, layout, true)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := unlinkSharedMemory(shmName); err != nil {
					t.Error(err)
				}
			})
			defer lane.close()
			encoded, err := encodeTaskRecord(task, layout.payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := lane.stageSlot(0, 1, task.TaskID, encoded); err != nil {
				t.Fatal(err)
			}
			if err := lane.publishSlot(0); err != nil {
				t.Fatal(err)
			}
			path, err := sharedMemoryPath(shmName)
			if err != nil {
				t.Fatal(err)
			}
			file, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			observer, err := openLaneDescriptor(file, layout, false)
			if err != nil {
				t.Fatal(err)
			}
			defer observer.close()
			row, err := observer.slot(0)
			if err != nil {
				t.Fatal(err)
			}
			_, payload, err := checkSlotPayload(row)
			if err != nil {
				t.Fatal(err)
			}
			got, err := decodeTaskRecord(payload)
			if err != nil || got != task {
				t.Fatalf("decoded task = %+v, %v, want %+v", got, err, task)
			}
			writerRow, err := lane.slot(0)
			if err != nil {
				t.Fatal(err)
			}
			clear(writerRow[slotHeaderSize:])
			if got != task {
				t.Fatal("decoded task retains references to shared slot storage")
			}
		})
	}
}

// TestTaskRecordRejectsInvalidData 校验字段约束、槽位容量和损坏记录。
func TestTaskRecordRejectsInvalidData(t *testing.T) {
	task := ForwardTask{
		TaskID: "epoch:1", SourceProcessID: "source", AppName: "app",
		FuncName: "B", SOName: "b.so", DataAddr: "token", SessionID: "session",
	}
	data, err := encodeTaskRecord(task, 128)
	if err != nil {
		t.Fatal(err)
	}
	for cut := range len(data) {
		if _, err := decodeTaskRecord(data[:cut]); !IsCode(err, CodeQueueRecoveryFailed) {
			t.Fatalf("prefix %d accepted: %v", cut, err)
		}
	}
	bad := bytes.Clone(data)
	bad[0]++
	if _, err := decodeTaskRecord(bad); !IsCode(err, CodeQueueRecoveryFailed) {
		t.Fatalf("unknown version: %v", err)
	}
	bad = bytes.Clone(data)
	bad[taskRecordHeaderSize] = 0xff
	if _, err := decodeTaskRecord(bad); !IsCode(err, CodeQueueRecoveryFailed) {
		t.Fatalf("invalid UTF-8: %v", err)
	}
	if _, err := decodeTaskRecord(append(bytes.Clone(data), 0)); !IsCode(err, CodeQueueRecoveryFailed) {
		t.Fatalf("trailing bytes: %v", err)
	}
	if _, err := encodeTaskRecord(task, uint32(len(data)-1)); !IsCode(err, CodeMessageTooLarge) {
		t.Fatalf("slot overflow: %v", err)
	}
	task.SessionID = strings.Repeat("x", 65536)
	if _, err := encodeTaskRecord(task, 1<<20); !IsCode(err, CodeMessageTooLarge) {
		t.Fatalf("field overflow: %v", err)
	}
	task.SessionID = ""
	if _, err := encodeTaskRecord(task, 128); !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("missing required field: %v", err)
	}
}
