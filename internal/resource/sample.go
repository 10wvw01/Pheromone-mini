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

func (c *sampleCache[T]) validAt(at time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return fresh(at, c.time)
}

// get 按 V0.6 §14.2 返回有效样本。缓存过期时，同一资源的并发调用共享一次读取。
func (c *sampleCache[T]) get(ctx context.Context, clock timing.Clock, read func() (T, time.Time, error)) (T, time.Time, error) {
	return c.load(ctx, clock, false, read)
}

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
		if !refresh && fresh(clock.Now(), c.time) {
			value, at := c.value, c.time
			if trace.TaskID != "" {
				perftrace.Detail("D02.cache_hit", trace)
			}
			c.mu.Unlock()
			return value, at, nil
		}
		// 第一个发现结果过期的调用负责采样，其余调用等待采样结束。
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

func (o *cacheObserver[T]) publish(value T, sequence uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || sequence <= o.latest {
		return
	}
	o.latest = sequence
	o.notify(value, sequence)
}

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
func rollingSample[T, S any](ctx context.Context, clock timing.Clock, readBase, readEnd func() (T, error),
	combine func(T, T, time.Duration, time.Time) (S, time.Time, error)) func() (S, time.Time, error) {
	var base T
	var start time.Time
	return func() (S, time.Time, error) {
		var zero S
		if err := ctx.Err(); err != nil {
			return zero, time.Time{}, err
		}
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

func waitForSample(ctx context.Context, ready <-chan struct{}) {
	select {
	case <-ctx.Done():
	case <-ready:
	}
}

// pair 按 V0.6 §14.2 的 100 ms 周期采样两次，以实际经过时间作为计算分母。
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
