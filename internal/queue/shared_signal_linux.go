//go:build linux

package queue

import (
	"context"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

const (
	futexWait      = 0
	futexWake      = 1
	signalRecheck  = 100 * time.Millisecond
	wakeAllWaiters = 1<<31 - 1
)

// sharedSignal 指向共享映射内自然对齐的 32 位事件序号。
// 映射的所有者必须等到等待者退出后才能解除映射。
type sharedSignal struct {
	word *uint32
}

// sequence 在检查队列条件之前读取事件序号。
func (s sharedSignal) sequence() uint32 {
	return atomic.LoadUint32(s.word)
}

// publish 在发布新的队列状态后更新序号，再唤醒共享该地址的订阅者。
func (s sharedSignal) publish() error {
	atomic.AddUint32(s.word, 1)
	return s.wake()
}

func (s sharedSignal) wake() error {
	_, _, errno := syscall.Syscall6(syscall.SYS_FUTEX, uintptr(unsafe.Pointer(s.word)),
		futexWake, wakeAllWaiters, 0, 0, 0)
	if errno != 0 {
		return errno
	}
	return nil
}

// wait 在序号等于 observed 时进入阻塞。返回后，调用方重新读取状态。
// 有界等待覆盖发布方在写入状态后、唤醒前退出的情况。
func (s sharedSignal) wait(ctx context.Context, observed uint32) error {
	return s.waitFor(ctx, observed, signalRecheck)
}

func (s sharedSignal) waitFor(ctx context.Context, observed uint32, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(deadline))
		if timeout <= 0 {
			return context.DeadlineExceeded
		}
	}
	ts := syscall.NsecToTimespec(timeout.Nanoseconds())
	_, _, errno := syscall.Syscall6(syscall.SYS_FUTEX, uintptr(unsafe.Pointer(s.word)),
		futexWait, uintptr(observed), uintptr(unsafe.Pointer(&ts)), 0, 0)
	switch errno {
	case 0, syscall.EAGAIN, syscall.EINTR, syscall.ETIMEDOUT:
		return ctx.Err()
	default:
		return errno
	}
}

// eventSignal 返回直连 lane 头部的事件计数器。现有 ABI 不含该字段。
func (l *laneMemory) eventSignal() (sharedSignal, error) {
	if !l.layout.binaryTasks {
		return sharedSignal{}, queueError(CodeQueueRecoveryFailed, "lane ABI has no shared event sequence")
	}
	return sharedSignal{word: (*uint32)(unsafe.Pointer(&l.data[laneEventOffset]))}, nil
}
