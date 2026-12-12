package queue

import (
	"errors"
	"sync"
	"testing"
)

// TestTaskInputConcurrentWritesAndRestartDeduplication 验证并发输入写入和重启后的去重。
// 参数：t 为测试上下文，用于断言及清理。
func TestTaskInputConcurrentWritesAndRestartDeduplication(t *testing.T) {
	cfg := testStorageConfig(t, "trywrite")
	identity := controlIdentity{bootID: [16]byte{1}, configDigest: [32]byte{2}}
	storage, err := openQueueStorage(cfg, identity, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.close()
	req := WriteRequest{
		QueueID: TaskInputQueueID, QueueGeneration: 1,
		Task: ForwardTask{
			TaskID: "epoch:1", SourceProcessID: "source", AppName: "app", FuncName: "fn",
			SOName: "fn.so", DataAddr: "mock://测试/1", SessionID: "session",
		},
	}

	type outcome struct {
		result WriteResult
		err    error
	}
	const callers = 8
	writes := make(chan outcome, callers)
	var group sync.WaitGroup
	for range callers {
		group.Add(1)
		go func() {
			defer group.Done()
			result, err := storage.tryWriteInput(req)
			writes <- outcome{result: result, err: err}
		}()
	}
	group.Wait()
	close(writes)
	fresh := 0
	for got := range writes {
		if got.err != nil || !got.result.Accepted {
			t.Fatalf("write = %+v, %v", got.result, got.err)
		}
		if !got.result.Duplicate {
			fresh++
		}
	}
	if fresh != 1 {
		t.Fatalf("duplicate writes committed %d slots", fresh)
	}
	if err := storage.close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := openQueueStorage(cfg, identity, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.close()
	if result, err := reopened.tryWriteInput(req); err != nil || !result.Duplicate {
		t.Fatalf("replay after reopen = %+v, %v", result, err)
	}
	conflict := req
	conflict.Task.DataAddr = "mock://data/different"
	var rpcErr *Error
	if _, err := reopened.tryWriteInput(conflict); !errors.As(err, &rpcErr) || rpcErr.Code != CodeTaskIDConflict {
		t.Fatalf("conflicting write = %v", err)
	}
	req.Task.TaskID = "epoch:2"
	if result, err := reopened.tryWriteInput(req); err != nil || result.Duplicate || !result.Accepted {
		t.Fatalf("second unique write = %+v, %v", result, err)
	}
	req.Task.TaskID = "epoch:3"
	if _, err := reopened.tryWriteInput(req); !errors.As(err, &rpcErr) || rpcErr.Code != CodeQueueFull {
		t.Fatalf("overflow write = %v", err)
	}
}
