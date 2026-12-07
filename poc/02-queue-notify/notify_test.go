//go:build linux

package notify

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	shmqueue "github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue"
)

func testPaths(t *testing.T) (string, string, string) {
	t.Helper()
	dir := t.TempDir()
	q1 := "/poc2_" + fmt.Sprint(os.Getpid()) + "_" + fmt.Sprint(time.Now().UnixNano())
	q2 := "/poc2out_" + fmt.Sprint(os.Getpid()) + "_" + fmt.Sprint(time.Now().UnixNano())
	t.Cleanup(func() { _ = shmqueue.UnlinkQueue(q1); _ = shmqueue.UnlinkQueue(q2) })
	return filepath.Join(dir, "queue.sock"), q1, q2
}

func specs(q1, q2 string) []QueueSpec {
	return []QueueSpec{{ID: q1, Name: q1, Capacity: 16, MaxBytes: 256}, {ID: q2, Name: q2, Capacity: 16, MaxBytes: 256}}
}

func TestProcessHelper(t *testing.T) {
	if os.Getenv("POC2_ROLE") != "queue-process" {
		return
	}
	socket := os.Getenv("POC2_SOCKET")
	q1 := os.Getenv("POC2_QUEUE1")
	q2 := os.Getenv("POC2_QUEUE2")
	s, err := StartServer(socket, specs(q1, q2))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(40)
	}
	_ = s
	fmt.Fprintln(os.Stdout, "SERVER_READY")
	select {}
}

func startServerProcess(t *testing.T, socket, q1, q2 string) (*exec.Cmd, *bufio.Scanner) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcessHelper$")
	cmd.Env = append(os.Environ(), "POC2_ROLE=queue-process", "POC2_SOCKET="+socket, "POC2_QUEUE1="+q1, "POC2_QUEUE2="+q2)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(stdout)
	ready := make(chan bool, 1)
	go func() { ready <- scanner.Scan() && strings.TrimSpace(scanner.Text()) == "SERVER_READY" }()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatal("Queue Process did not become ready")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Queue Process startup timeout")
	}
	return cmd, scanner
}

func killServerProcess(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
}

func openClientQueue(t *testing.T, name string) *shmqueue.Queue {
	t.Helper()
	q, err := shmqueue.OpenQueue(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close(); _ = shmqueue.UnlinkQueue(name) })
	return q
}

func TestNotifyWakesAllSubscribersAndWaitBlocks(t *testing.T) {
	socket, q1, q2 := testPaths(t)
	s, err := StartServer(socket, specs(q1, q2))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := openClientQueue(t, q1)
	sub1, err := Subscribe(socket, q1)
	if err != nil {
		t.Fatal(err)
	}
	defer sub1.Close()
	sub2, err := Subscribe(socket, q1)
	if err != nil {
		t.Fatal(err)
	}
	defer sub2.Close()

	waited := make(chan error, 1)
	go func() { waited <- sub1.Wait(context.Background()) }()
	select {
	case err := <-waited:
		t.Fatalf("Wait returned before Notify: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if err := q.Write([]byte("wake-all"), time.Second); err != nil {
		t.Fatal(err)
	}
	n, err := Notify(socket, q1)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("notified subscribers=%d want 2", n)
	}
	select {
	case err := <-waited:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("first subscriber did not wake")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := sub2.Wait(ctx); err != nil {
		t.Fatalf("second subscriber did not wake: %v", err)
	}
	messages, err := Drain(q)
	if err != nil || len(messages) != 1 || string(messages[0]) != "wake-all" {
		t.Fatalf("drain got=%q err=%v", messages, err)
	}
}

func TestSubscribeAfterWriteWithoutNotifyFindsExistingData(t *testing.T) {
	socket, q1, q2 := testPaths(t)
	s, err := StartServer(socket, specs(q1, q2))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := openClientQueue(t, q1)
	if err := q.Write([]byte("written-before-subscribe"), time.Second); err != nil {
		t.Fatal(err)
	}
	sub, err := Subscribe(socket, q1)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	messages, err := WaitForData(ctx, q, sub)
	if err != nil || len(messages) != 1 || string(messages[0]) != "written-before-subscribe" {
		t.Fatalf("WaitForData got=%q err=%v", messages, err)
	}
}

func TestQueueProcessRestartReconnectAndScanAfterLostNotify(t *testing.T) {
	socket, q1, q2 := testPaths(t)
	cmd, _ := startServerProcess(t, socket, q1, q2)
	q := openClientQueue(t, q1)
	sub1, err := Subscribe(socket, q1)
	if err != nil {
		t.Fatal(err)
	}
	// Confirm the old connection is established before the service is killed.
	killServerProcess(t, cmd)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := sub1.Wait(ctx); err == nil {
		t.Fatal("expected old subscription to fail after Queue Process death")
	}
	_ = sub1.Close()

	// Queue payload is committed while the notification service is down.
	if err := q.Write([]byte("survives-queue-process-restart"), time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := Notify(socket, q1); err == nil {
		t.Fatal("Notify should fail while Queue Process is down")
	}

	cmd2, _ := startServerProcess(t, socket, q1, q2)
	defer killServerProcess(t, cmd2)
	sub2, err := Subscribe(socket, q1)
	if err != nil {
		t.Fatal(err)
	}
	defer sub2.Close()
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	messages, err := WaitForData(ctx2, q, sub2)
	if err != nil || len(messages) != 1 || string(messages[0]) != "survives-queue-process-restart" {
		t.Fatalf("reconnected watcher got=%q err=%v", messages, err)
	}
}

func TestQueueIDsAreIsolated(t *testing.T) {
	socket, q1, q2 := testPaths(t)
	s, err := StartServer(socket, specs(q1, q2))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	sub1, err := Subscribe(socket, q1)
	if err != nil {
		t.Fatal(err)
	}
	defer sub1.Close()
	sub2, err := Subscribe(socket, q2)
	if err != nil {
		t.Fatal(err)
	}
	defer sub2.Close()
	if _, err := Notify(socket, q1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := sub1.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel2()
	if err := sub2.Wait(ctx2); err == nil {
		t.Fatal("queue 2 subscriber received queue 1 notification")
	}
}

func TestSocketPermissionIsOwnerOnly(t *testing.T) {
	socket, q1, q2 := testPaths(t)
	s, err := StartServer(socket, specs(q1, q2))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	info, err := os.Stat(socket)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("socket mode=%o want 600", info.Mode().Perm())
	}
	conn, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
}

func TestExpiredConsumerLeaseWakesBlockedWatcher(t *testing.T) {
	socket, q1, q2 := testPaths(t)
	s, err := StartServer(socket, specs(q1, q2))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := openClientQueue(t, q1)
	if err := q.Write([]byte("lease-recovery-wakeup"), time.Second); err != nil {
		t.Fatal(err)
	}
	token, err := shmqueue.NewLeaseToken()
	if err != nil {
		t.Fatal(err)
	}
	lease, err := q.Lease(token, 60*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := Subscribe(socket, q1)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := sub.Wait(ctx); err != nil {
		t.Fatalf("reaper did not wake watcher after lease expiry: %v", err)
	}
	token2, _ := shmqueue.NewLeaseToken()
	lease2, err := q.Lease(token2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if lease2.Sequence != lease.Sequence || string(lease2.Payload) != "lease-recovery-wakeup" {
		t.Fatalf("lease not redelivered: %+v", lease2)
	}
	if err := q.Ack(token2, lease2.Sequence); err != nil {
		t.Fatal(err)
	}
}

func TestStartServerRejectsDuplicateActiveSocket(t *testing.T) {
	socket, q1, q2 := testPaths(t)
	s, err := StartServer(socket, specs(q1, q2))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := StartServer(socket, specs(q1, q2)); err != ErrAlreadyRunning {
		t.Fatalf("second server start error=%v want %v", err, ErrAlreadyRunning)
	}
}
