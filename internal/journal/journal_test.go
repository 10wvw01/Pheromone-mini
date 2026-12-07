//go:build linux

package journal

import (
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"triggerEngine/internal/contract"
)

func TestEnvelopeSurvivesCloseAndAttach(t *testing.T) {
	name := fmt.Sprintf("/ph_journal_test_%d_%d", os.Getpid(), time.Now().UnixNano())
	j, err := OpenOrCreate(name, 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close(); _ = j.Unlink() })
	task := Task{
		Version: contract.TaskEnvelopeVersion, TaskID: "task-1", SourceProcessInstanceID: "p1-1",
		AppName: "app", FuncName: "f", SOName: "f.so", SessionID: "session",
		DataRef: "opaque-token", Resource: contract.ResourceSpec{CPUCores: 0.1, MemoryMB: 16},
	}
	if _, created, err := j.Create(task); err != nil || !created {
		t.Fatalf("create: %v %v", created, err)
	}
	if _, err := j.Transition(task.TaskID, Created, NodePending, nil); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	attached, err := Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer attached.Close()
	got, err := attached.Get(task.TaskID)
	if err != nil || got.Task != task || got.State != NodePending {
		t.Fatalf("record=%+v err=%v", got, err)
	}
	task.DataRef = "other"
	if _, _, err := attached.Create(task); !errors.Is(err, ErrTaskIDConflict) {
		t.Fatal(err)
	}
}
