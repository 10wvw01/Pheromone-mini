//go:build linux

package queue

import (
	"context"
	"crypto/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"triggerEngine/internal/ipc"
)

// TestSharedSignalAcrossProcess 验证进程之间传递共享区描述符、发布任务和阻塞唤醒。
func TestSharedSignalAcrossProcess(t *testing.T) {
	layout := laneLayout{generation: 1, capacity: 1, payload: 128, kind: QueueTypeTaskInput, binaryTasks: true}
	name := "/pheromone-signal-" + rand.Text()
	lane, err := openLaneMemory(name, layout, true)
	if err != nil {
		t.Fatal(err)
	}
	defer lane.close()
	defer unlinkSharedMemory(name)
	path, err := sharedMemoryPath(name)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	address := &net.UnixAddr{Name: filepath.Join(t.TempDir(), "shm.sock"), Net: "unixpacket"}
	listener, err := net.ListenUnix("unixpacket", address)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	if err := listener.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSharedSignalPeer$")
	child.Env = append(os.Environ(), "PHEROMONE_SIGNAL_TEST_SOCKET="+address.Name)
	child.Stdout, child.Stderr = os.Stdout, os.Stderr
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		_ = child.Wait()
	}()

	conn, err := listener.AcceptUnix()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := ipc.SendSharedDescriptor(conn, file, []byte("task-lane")); err != nil {
		t.Fatal(err)
	}
	ack := make([]byte, 1)
	if _, err := conn.Read(ack); err != nil || ack[0] != 'w' {
		t.Fatalf("child did not confirm initial wait: %q, %v", ack, err)
	}

	task := ForwardTask{TaskID: "epoch:1", SourceProcessID: "source", AppName: "app",
		FuncName: "B", SOName: "b.so", DataAddr: "data", SessionID: "session"}
	payload, err := lane.encodeTask(task, layout.payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := lane.stageSlot(0, 1, task.TaskID, payload); err != nil {
		t.Fatal(err)
	}
	if err := lane.publishSlot(0); err != nil {
		t.Fatal(err)
	}
	signal, err := lane.eventSignal()
	if err != nil {
		t.Fatal(err)
	}

	if err := signal.publish(); err != nil {
		t.Fatal(err)
	}
	metadata := make([]byte, 64)
	n, err := conn.Read(metadata)
	if err != nil || string(metadata[:n]) != task.TaskID {
		t.Fatalf("child decoded task = %q, %v", metadata[:n], err)
	}
	if err := child.Wait(); err != nil {
		t.Fatal(err)
	}
}

// TestSharedSignalPeer 是跨进程测试的消费者，收到描述符后直接从映射读任务。
func TestSharedSignalPeer(t *testing.T) {
	path := os.Getenv("PHEROMONE_SIGNAL_TEST_SOCKET")
	if path == "" {
		t.Skip("subprocess for TestSharedSignalAcrossProcess")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	conn, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: path, Net: "unixpacket"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	metadata := make([]byte, 16)
	file, n, err := ipc.ReceiveSharedDescriptor(conn, metadata)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if string(metadata[:n]) != "task-lane" {
		t.Fatalf("unexpected grant metadata %q", metadata[:n])
	}
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, file.Fd(), syscall.F_GETFD, 0)
	if errno != 0 || flags&syscall.FD_CLOEXEC == 0 {
		t.Fatalf("received descriptor must be close-on-exec: flags=%d errno=%v", flags, errno)
	}
	layout := laneLayout{generation: 1, capacity: 1, payload: 128, kind: QueueTypeTaskInput, binaryTasks: true}
	lane, err := openLaneDescriptor(file, layout, false)
	if err != nil {
		t.Fatal(err)
	}
	defer lane.close()
	signal, err := lane.eventSignal()
	if err != nil {
		t.Fatal(err)
	}

	observed := signal.sequence()
	if _, err := conn.Write([]byte("w")); err != nil {
		t.Fatal(err)
	}
	for signal.sequence() == observed {
		if err := signal.wait(ctx, observed); err != nil {
			t.Fatal(err)
		}
	}
	expected := ForwardTask{TaskID: "epoch:1", SourceProcessID: "source", AppName: "app",
		FuncName: "B", SOName: "b.so", DataAddr: "data", SessionID: "session"}
	row, err := lane.slot(0)
	if err != nil || loadState(row) != SlotReady {
		t.Fatalf("expected ready slot: %v", err)
	}
	_, payload, err := checkSlotPayload(row)
	if err != nil {
		t.Fatal(err)
	}
	task, err := lane.decodeTask(payload)
	if err != nil || task != expected {
		t.Fatalf("mapped task = %+v, %v", task, err)
	}
	if _, err := conn.Write([]byte(task.TaskID)); err != nil {
		t.Fatal(err)
	}
}

// A writer can exit after publishing READY and before issuing FUTEX_WAKE.
func TestReadableWatchRechecksAndClosesItsOwnMapping(t *testing.T) {
	layout := laneLayout{generation: 1, capacity: 1, payload: 128, kind: QueueTypeTaskInput, binaryTasks: true}
	name := "/pheromone-watch-" + rand.Text()
	writer, err := openLaneMemory(name, layout, true)
	if err != nil {
		t.Fatal(err)
	}
	defer unlinkSharedMemory(name)
	defer writer.close()
	reader, err := openLaneMemory(name, layout, false)
	if err != nil {
		t.Fatal(err)
	}
	watch, err := startReadableWatch(t.Context(), SubscriptionSnapshot{QueueID: TaskInputQueueID, QueueGeneration: 1}, reader)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()

	row, err := writer.slot(0)
	if err != nil {
		t.Fatal(err)
	}
	storeState(row, SlotReady)
	select {
	case _, ok := <-watch.Wake:
		if !ok || !watch.HasReady() {
			t.Fatal("watch did not expose the published slot")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("readable condition was lost without a futex wake")
	}
	watch.Close()
	if reader.data != nil || loadState(row) != SlotReady {
		t.Fatal("closing the watch should release only the reader mapping")
	}
	for range watch.Wake {
		// Drain any hint posted just before cancellation.
	}
}
