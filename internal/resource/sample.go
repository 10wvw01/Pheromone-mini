package resource

import (
	"context"
	"fmt"
	"sync"
	"time"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/timing"
)

const (
	sampleInterval = 100 * time.Millisecond
	sampleMaxAge   = 200 * time.Millisecond
	// A late background read must not average over an arbitrarily old window.
	maxRollingWindow = 150 * time.Millisecond
)

// fresh 按 V0.6 §14.2 检查采样时间，年龄超过 200 ms 或位于未来时需刷新。
// 参数：now 为用于计算时效的当前时间；at 为预期触发时刻。
// 返回：采样时刻仍位于规定有效窗口内时为 true。
func fresh(now, at time.Time) bool {
	age := now.Sub(at)
	return !at.IsZero() && age >= 0 && age <= sampleMaxAge
}

// sampleCache 按 V0.6 §14.2 共享有效结果，并合并同一资源的并发刷新。
type sampleCache[T any] struct {
	mu        sync.Mutex
	value     T
	time      time.Time
	refresh   chan struct{}
	started   chan struct{}
	sequence  uint64
	observers map[*cacheObserver[T]]struct{}
}

// validAt 判断样本在指定时刻是否可用。
// 参数：at 为预期触发时刻。
// 返回：样本在传入时间仍可用时为 true。
func (c *sampleCache[T]) validAt(at time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return fresh(at, c.time)
}

// get 按 V0.6 §14.2 返回有效样本。缓存过期时，同一资源的并发调用共享一次读取。
// 参数：ctx 为控制等待、取消和截止时间的上下文；clock 为timing.Clock 值；read 为采集下一份原始资源读数的回调。
// 返回：T 值；对应时刻；操作失败原因，成功时为 nil。
func (c *sampleCache[T]) get(ctx context.Context, clock timing.Clock, read func() (T, time.Time, error)) (T, time.Time, error) {
	return c.load(ctx, clock, false, read)
}

// load 读取当前共享采样状态。
// 参数：ctx 为控制等待、取消和截止时间的上下文；clock 为timing.Clock 值；refresh 为是否成功、命中或满足该函数所述条件；read 为采集下一份原始资源读数的回调。
// 返回：T 值；对应时刻；操作失败原因，成功时为 nil。
func (c *sampleCache[T]) load(ctx context.Context, clock timing.Clock, refresh bool, read func() (T, time.Time, error)) (T, time.Time, error) {
	var trace perftrace.Record
	if perftrace.Detailed() {
		trace, _ = ctx.Value(perftrace.ScopeKey).(perftrace.Record)
	}
	for {
		if trace.TaskID != "" {
			perftrace.Detail("D02.cache_lock_request", trace)
		}
		c.mu.Lock()
		if trace.TaskID != "" {
			perftrace.Detail("D02.cache_lock_acquired", trace)
		}
		// 在采样仍新鲜时复用共享值，降低并发资源读取的探测成本。
		if !refresh && fresh(clock.Now(), c.time) {
			value, at := c.value, c.time
			if trace.TaskID != "" {
				perftrace.Detail("D02.cache_hit", trace)
			}
			c.mu.Unlock()
			return value, at, nil
		}
		// 第一个发现结果过期的调用负责采样，其余调用等待采样结束。
		// 由第一个读者创建刷新任务，其余读者等待同一次刷新完成。
		if c.refresh == nil {
			c.refresh = make(chan struct{})
			c.mu.Unlock()
			if trace.TaskID != "" {
				perftrace.Detail("D02.sample_start", trace)
			}
			value, at, err := read()
			if trace.TaskID != "" {
				perftrace.Detail("D02.sample_end", trace)
			}
			c.mu.Lock()
			var observers []*cacheObserver[T]
			var sequence uint64
			if err == nil {
				c.value, c.time = value, at
				c.sequence++
				sequence = c.sequence
				for observer := range c.observers {
					observers = append(observers, observer)
				}
			}
			close(c.refresh)
			c.refresh = nil
			c.mu.Unlock()
			for _, observer := range observers {
				observer.publish(value, sequence)
			}
			return value, at, err
		}
		// 等待期间释放互斥锁，并允许当前请求独立取消。
		wait := c.refresh
		c.mu.Unlock()
		if trace.TaskID != "" {
			perftrace.Detail("D02.wait_start", trace)
		}
		select {
		case <-ctx.Done():
			var zero T
			return zero, time.Time{}, ctx.Err()
		case <-wait:
		}
		if trace.TaskID != "" {
			perftrace.Detail("D02.wait_end", trace)
		}
	}
}

type cacheObserver[T any] struct {
	mu     sync.Mutex
	latest uint64
	closed bool
	notify func(T, uint64)
}

// publish 提交新样本并唤醒订阅者。
// 参数：value 为T 值；sequence 为当前槽位或报告的序号。
func (o *cacheObserver[T]) publish(value T, sequence uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || sequence <= o.latest {
		return
	}
	o.latest = sequence
	o.notify(value, sequence)
}

// observe 观察当前样本及其更新状态。
// 参数：ctx 为控制等待、取消和截止时间的上下文；clock 为timing.Clock 值；notify 为快照提交后调用的订阅回调；closeStream 为用于关闭底层数据流的回调。
func (c *sampleCache[T]) observe(ctx context.Context, clock timing.Clock, notify func(T, uint64), closeStream func()) {
	observer := &cacheObserver[T]{notify: notify}
	observer.mu.Lock()
	c.mu.Lock()
	if c.observers == nil {
		c.observers = make(map[*cacheObserver[T]]struct{})
	}
	c.observers[observer] = struct{}{}
	at, value, sequence := c.time, c.value, c.sequence
	c.mu.Unlock()
	if fresh(clock.Now(), at) {
		observer.latest = sequence
		notify(value, sequence)
	}
	observer.mu.Unlock()
	context.AfterFunc(ctx, func() {
		c.mu.Lock()
		delete(c.observers, observer)
		c.mu.Unlock()
		observer.mu.Lock()
		observer.closed = true
		closeStream()
		observer.mu.Unlock()
	})
}

// startRefresh starts one worker per cache and signals completion of its first attempt.
// startRefresh 在需要时启动异步刷新。
// 参数：ctx 为控制等待、取消和截止时间的上下文；workers 为要启动的工作协程数；clock 为timing.Clock 值；read 为采集下一份原始资源读数的回调。
// 返回：接收通道 <-chan struct{}。
func (c *sampleCache[T]) startRefresh(ctx context.Context, workers *sync.WaitGroup, clock timing.Clock, read func() (T, time.Time, error)) <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started != nil {
		return c.started
	}
	started := make(chan struct{})
	c.started = started
	workers.Add(1)
	go func() {
		defer workers.Done()
		_, _, err := c.load(ctx, clock, true, read)
		close(started)
		for ctx.Err() == nil {
			if err != nil {
				if waitUntil(ctx, clock, clock.Now().Add(sampleInterval)) != nil {
					return
				}
			}
			_, _, err = c.load(ctx, clock, true, read)
		}
	}()
	return started
}

// rollingSample keeps its baseline private to a single background worker.
// rollingSample 维护用于速率计算的滚动样本。
// 参数：ctx 为控制等待、取消和截止时间的上下文；clock 为timing.Clock 值；readBase 为用于该步骤的回调 func() (T, error)；readEnd 为用于该步骤的回调 func() (T, error)；combine 为用于该步骤的回调 func(T, T, time.Duration, time.Time) (S, time.Time, error)。
// 返回：用于该步骤的回调 func() (S, time.Time, error)。
func rollingSample[T, S any](ctx context.Context, clock timing.Clock, readBase, readEnd func() (T, error),
	combine func(T, T, time.Duration, time.Time) (S, time.Time, error)) func() (S, time.Time, error) {
	var base T
	var start time.Time
	return func() (S, time.Time, error) {
		var zero S
		if err := ctx.Err(); err != nil {
			return zero, time.Time{}, err
		}
		// 窗口起点无效或过旧时重新读计数器，避免用不合理的窗口计算速率。
		if age := clock.Now().Sub(start); start.IsZero() || age < 0 || age > maxRollingWindow {
			first, err := readBase()
			if err != nil {
				start = time.Time{}
				return zero, time.Time{}, err
			}
			base, start = first, clock.Now()
		}
		if err := waitUntil(ctx, clock, start.Add(sampleInterval)); err != nil {
			return zero, time.Time{}, err
		}
		if at := clock.Now(); at.Sub(start) > maxRollingWindow {
			elapsed := at.Sub(start)
			start = time.Time{}
			return zero, at, ComputeFailure(fmt.Errorf("rolling sampling interval exceeded: %s", elapsed))
		}
		end, err := readEnd()
		if err != nil {
			start = time.Time{}
			return zero, time.Time{}, err
		}
		at := clock.Now()
		elapsed := at.Sub(start)
		if elapsed < sampleInterval || elapsed > maxRollingWindow {
			start = time.Time{}
			return zero, at, ComputeFailure(fmt.Errorf("rolling sampling interval out of range: %s", elapsed))
		}
		sample, at, err := combine(base, end, elapsed, at)
		base, start = end, at
		if err != nil {
			start = time.Time{}
		}
		return sample, at, err
	}
}

// waitUntil 等待到指定采样时刻。
// 参数：ctx 为控制等待、取消和截止时间的上下文；clock 为timing.Clock 值；due 为对应时刻。
// 返回：操作失败原因，成功时为 nil。
func waitUntil(ctx context.Context, clock timing.Clock, due time.Time) error {
	timer := clock.NewTimerAt(due)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C():
		return ctx.Err()
	}
}

// waitForSample 等待所需样本可用。
// 参数：ctx 为控制等待、取消和截止时间的上下文；ready 为接收通道 <-chan struct{}。
func waitForSample(ctx context.Context, ready <-chan struct{}) {
	select {
	case <-ctx.Done():
	case <-ready:
	}
}

// pair 按 V0.6 §14.2 的 100 ms 周期采样两次，以实际经过时间作为计算分母。
// 参数：ctx 为控制等待、取消和截止时间的上下文；clock 为timing.Clock 值；read 为采集下一份原始资源读数的回调。
// 返回：起止两份原始样本、实际采样间隔、第二次读完的时刻及采样错误。
func pair[T any](ctx context.Context, clock timing.Clock, read func() (T, error)) (a, b T, elapsed time.Duration, at time.Time, err error) {
	if err = ctx.Err(); err != nil {
		return
	}
	if a, err = read(); err != nil {
		return
	}
	// 从第一次读取完成时计时，按实际经过的时长计算资源使用率。
	start := clock.Now()
	if err = waitUntil(ctx, clock, start.Add(sampleInterval)); err != nil {
		return
	}
	if b, err = read(); err != nil {
		return
	}
	at = clock.Now()
	elapsed = at.Sub(start)
	if elapsed <= 0 {
		err = ComputeFailure(fmt.Errorf("nonpositive sampling interval"))
	}
	return
}
