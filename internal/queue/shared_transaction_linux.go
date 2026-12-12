//go:build linux

package queue

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"triggerEngine/internal/perftrace"
)

// sharedTransactionState 是共享区内自然对齐的事务控制字。
// 纪元为零表示控制区尚未启用。Dirty 为非零表示持锁进程留下了未完成写入。
type sharedTransactionState struct {
	Epoch            uint64
	Dirty            uint32
	Events           uint32
	Released         uint32
	RegistryRevision uint32
}

const sharedTransactionSize = int(unsafe.Sizeof(sharedTransactionState{}))

// sharedTransaction 管理独立打开的跨进程事务锁及其共享事务状态。
// 每个进程和对象需要独立 open 获取锁文件。dup 或直接复用同一个 SCM_RIGHTS
// 锁描述符会共享 open file description，flock 无法在这两者之间互斥。
type sharedTransaction struct {
	mu        sync.Mutex
	lock      *os.File
	state     *sharedTransactionState
	timerWait bool
}

// run 在当前纪元下执行一次共享写入。恢复函数必须完成或撤销遗留的持久决策，
// 操作函数只在共享状态已经一致时返回 nil。非 nil 结果保留 Dirty，后续写入先恢复。
func (t *sharedTransaction) run(ctx context.Context, epoch uint64, recover func() error, operation func() error) error {
	return t.runTraced(ctx, epoch, recover, operation, perftrace.Record{})
}

func (t *sharedTransaction) runTraced(ctx context.Context, epoch uint64, recover func() error, operation func() error, trace perftrace.Record) error {
	perftrace.Detail("queue.shared.local_lock_request", trace)
	t.mu.Lock()
	defer t.mu.Unlock()
	perftrace.Detail("queue.shared.local_lock_acquired", trace)
	if err := t.lockContext(ctx, trace); err != nil {
		return err
	}
	events := sharedSignal{word: &t.state.Events}
	observed := events.sequence()
	defer func() {
		changed := events.sequence() != observed
		t.unlock(trace)
		if changed {
			_ = events.wake()
		}
	}()

	if epoch == 0 || atomic.LoadUint64(&t.state.Epoch) != epoch {
		return queueError(CodeQueueProcessUnavailable, "shared transaction epoch changed")
	}
	if atomic.LoadUint32(&t.state.Dirty) != 0 {
		if err := recover(); err != nil {
			return err
		}
	}
	atomic.StoreUint32(&t.state.Dirty, 1)
	if err := operation(); err != nil {
		return err
	}
	atomic.StoreUint32(&t.state.Dirty, 0)
	return nil
}

// lockContext waits for an explicit unlock, with a bounded recheck for process exit.
func (t *sharedTransaction) lockContext(ctx context.Context, trace perftrace.Record) error {
	signal := sharedSignal{word: &t.state.Released}
	perftrace.Detail("queue.shared.flock_request", trace)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		observed := signal.sequence()
		err := syscall.Flock(int(t.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		switch {
		case err == nil:
			perftrace.Detail("queue.shared.flock_acquired", trace)
			return nil
		case errors.Is(err, syscall.EINTR):
			continue
		case !errors.Is(err, syscall.EWOULDBLOCK):
			return err
		}
		trace.Value++
		perftrace.Detail("queue.shared.flock_conflict", trace)
		if !t.timerWait {
			if err := signal.waitFor(ctx, observed, time.Millisecond); err != nil {
				return err
			}
			continue
		}
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (t *sharedTransaction) unlock(trace perftrace.Record) {
	for {
		err := syscall.Flock(int(t.lock.Fd()), syscall.LOCK_UN)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err == nil {
			perftrace.Detail("queue.shared.flock_released", trace)
			if !t.timerWait {
				_ = (sharedSignal{word: &t.state.Released}).publish()
			}
		}
		return
	}
}
