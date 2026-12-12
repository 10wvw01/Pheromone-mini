// Package testclock provides deterministic time for internal tests.
package testclock

import (
	"context"
	"sync"
	"time"

	"triggerEngine/internal/timing"
)

type Clock struct {
	mu      sync.Mutex
	now     time.Time
	timers  map[*timer]time.Time
	changed chan struct{}
}

// New 创建可手动推进的测试时钟。
// 返回：指向 Clock 的引用。
func New() *Clock {
	return &Clock{now: time.Unix(1_000, 0), timers: make(map[*timer]time.Time), changed: make(chan struct{})}
}

// Now 读取当前虚拟时间。
// 返回：对应时刻。
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimerAt 登记指定时刻触发的虚拟计时器。
// 参数：at 为预期触发时刻。
// 返回：timing.Timer 值。
func (c *Clock) NewTimerAt(at time.Time) timing.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &timer{clock: c, ch: make(chan time.Time, 1)}
	if !at.After(c.now) {
		t.ch <- c.now
	} else {
		c.timers[t] = at
		c.signal()
	}
	return t
}

// Advance 推进虚拟时间并触发到期计时器。
// 参数：d 为时间增量。
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for t, due := range c.timers {
		if !c.now.Before(due) {
			t.ch <- c.now
			delete(c.timers, t)
		}
	}
	c.signal()
}

// WaitTimer 等待指定时刻的计时器被登记。
// 参数：ctx 为控制等待、取消和截止时间的上下文；at 为预期触发时刻。
// 返回：操作失败原因，成功时为 nil。
func (c *Clock) WaitTimer(ctx context.Context, at time.Time) error {
	return c.WaitTimers(ctx, at, 1)
}

// WaitTimers waits until at least count timers are registered for at.
// WaitTimers 等待指定时刻登记足量计时器。
// 参数：ctx 为控制等待、取消和截止时间的上下文；at 为预期触发时刻；count 为预期或已处理的条目数。
// 返回：操作失败原因，成功时为 nil。
func (c *Clock) WaitTimers(ctx context.Context, at time.Time, count int) error {
	for {
		c.mu.Lock()
		matching := 0
		for _, due := range c.timers {
			if due.Equal(at) {
				matching++
			}
		}
		wait := c.changed
		c.mu.Unlock()
		if matching >= count {
			return nil
		}
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Pending 统计尚未触发的计时器。
// 返回：当前尚未触发的虚拟计时器数量。
func (c *Clock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// signal 唤醒等待时钟状态变更的测试。
func (c *Clock) signal() {
	close(c.changed)
	c.changed = make(chan struct{})
}

type timer struct {
	clock *Clock
	ch    chan time.Time
}

// C 取得虚拟计时器触发通道。
// 返回：接收通道 <-chan time.Time。
func (t *timer) C() <-chan time.Time { return t.ch }

// Stop 取消虚拟计时器。
func (t *timer) Stop() {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	delete(t.clock.timers, t)
	t.clock.signal()
}
