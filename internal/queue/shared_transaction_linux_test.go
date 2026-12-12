//go:build linux

package queue

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

// TestSharedTransactionRecoversDeadWriter 验证内核在进程退出时释放事务锁，
// 下一次写入按 Dirty 标记先恢复旧状态，并拒绝旧纪元写入。
func TestSharedTransactionRecoversDeadWriter(t *testing.T) {
	lockPath := filepath.Join(t.TempDir(), "transactions")
	lock, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := lock.Truncate(4096); err != nil {
		t.Fatal(err)
	}
	data, err := syscall.Mmap(int(lock.Fd()), 0, 4096, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Munmap(data)
	state := (*sharedTransactionState)(unsafe.Pointer(&data[0]))
	atomic.StoreUint64(&state.Epoch, 1)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestInterruptedSharedTransactionPeer$")
	cmd.Env = append(os.Environ(), "PHEROMONE_TRANSACTION_TEST_FILE="+lockPath)
	cmd.Stderr = os.Stderr
	ready, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer ready.Close()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	notice := make([]byte, 1)
	if _, err := ready.Read(notice); err != nil || notice[0] != 'w' {
		t.Fatalf("writer did not reach interruption point: %q %v", notice, err)
	}

	tx := sharedTransaction{lock: lock, state: state}
	lockedCtx, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	unexpected := func() error { return errors.New("writer unexpectedly obtained lock") }
	if err := tx.run(lockedCtx, 1, unexpected, unexpected); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("another writer still holds the lock: %v", err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exited *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exited) {
		t.Fatalf("expected killed subprocess, got %v", err)
	}

	recover := func() error {
		if data[sharedTransactionSize] != 42 {
			return fmt.Errorf("interrupted write missing: %d", data[sharedTransactionSize])
		}
		data[sharedTransactionSize] = 0
		return nil
	}
	operation := func() error {
		if data[sharedTransactionSize] != 0 {
			return errors.New("operation ran before recovery")
		}
		data[sharedTransactionSize] = 7
		return nil
	}
	if err := tx.run(ctx, 1, recover, operation); err != nil {
		t.Fatal(err)
	}
	if data[sharedTransactionSize] != 7 || atomic.LoadUint32(&state.Dirty) != 0 {
		t.Fatalf("commit = %d, dirty = %d", data[sharedTransactionSize], atomic.LoadUint32(&state.Dirty))
	}
	if got := atomic.LoadUint32(&state.Released); got != 1 {
		t.Fatalf("normal unlock notifications after crash recovery = %d, want 1", got)
	}
	atomic.StoreUint64(&state.Epoch, 2)
	if err := tx.run(ctx, 1, unexpected, unexpected); !IsCode(err, CodeQueueProcessUnavailable) {
		t.Fatalf("stale writer must be rejected: %v", err)
	}
}

// TestInterruptedSharedTransactionPeer 在持锁写入时等待父进程终止它。
func TestInterruptedSharedTransactionPeer(t *testing.T) {
	path := os.Getenv("PHEROMONE_TRANSACTION_TEST_FILE")
	if path == "" {
		t.Skip("subprocess for TestSharedTransactionRecoversDeadWriter")
	}
	lock, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	data, err := syscall.Mmap(int(lock.Fd()), 0, 4096, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Munmap(data)
	tx := sharedTransaction{lock: lock, state: (*sharedTransactionState)(unsafe.Pointer(&data[0]))}
	if err := tx.run(t.Context(), 1, func() error { return errors.New("unexpected initial recovery") }, func() error {
		data[sharedTransactionSize] = 42
		if _, err := os.Stdout.Write([]byte("w")); err != nil {
			return err
		}
		// The parent observes contention and kills this process while Dirty is set.
		<-time.After(time.Minute)
		return errors.New("writer was not interrupted")
	}); err != nil {
		t.Fatal(err)
	}
}
