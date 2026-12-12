package shm

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"triggerEngine/api"
)

// testPool 构造测试池并登记清理。
// 参数：t 为测试上下文，用于断言及清理；c 为槽位和桶的布局配置。
// 返回：底层共享对象池。
func testPool(t *testing.T, c PoolConfig) *ShmPool {
	t.Helper()
	p, err := NewShmPool(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// TestLayoutAndAlloc 检查池布局和槽位分配。
// 参数：t 为测试上下文，用于断言及清理。
func TestLayoutAndAlloc(t *testing.T) {
	p := testPool(t, PoolConfig{64, 8, 2, 2})
	if uintptr(unsafe.Pointer(&p.data[0]))%64 != 0 {
		t.Fatal("region is not aligned")
	}
	for _, off := range []int{p.l.meta, p.l.rings, p.l.free, p.l.slots, p.l.stride, p.l.ringStride, p.l.total} {
		if off%64 != 0 {
			t.Fatal("layout not aligned", off)
		}
	}
	for i := uint32(0); i < 8; i++ {
		idx, ok := p.Alloc()
		if !ok || idx != i {
			t.Fatal(idx, ok)
		}
	}
	if _, ok := p.Alloc(); ok || p.Stats().AllocFail != 1 {
		t.Fatal(p.Stats())
	}
	for i := uint32(0); i < 8; i++ {
		p.Free(i)
	}
	p.Free(0)
	if st, gen, _, _, _ := p.SlotState(0); st != Free || gen != 2 {
		t.Fatal(st, gen)
	}
	if stats := p.Stats(); stats.FreeSlots != 8 || stats.DoubleFree != 1 {
		t.Fatal(stats)
	}
	if _, err := NewShmPool(PoolConfig{64, 3, 1, 2}); err == nil {
		t.Fatal("accepted invalid config")
	}
}

// TestWriteAndPush 验证槽位写入和桶发布。
// 参数：t 为测试上下文，用于断言及清理。
func TestWriteAndPush(t *testing.T) {
	p := testPool(t, PoolConfig{8, 8, 1, 2})
	var state BadStateError
	if err := p.Write(0, 1, 0, []byte("abc")); !errors.As(err, &state) {
		t.Fatal(err)
	}
	var large TooLargeError
	for i := 0; i < 3; i++ {
		idx, ok := p.Alloc()
		if !ok {
			t.Fatal("alloc failed")
		}
		if err := p.Write(idx, uint64(i), 0, make([]byte, 9)); !errors.As(err, &large) {
			t.Fatal(err)
		}
		if st, _, _, _, _ := p.SlotState(idx); st != Allocated {
			t.Fatal(st)
		}
		if err := p.Write(idx, uint64(i), 0, []byte("abc")); err != nil {
			t.Fatal(err)
		}
		err := p.PushBucket(0, idx)
		if i == 2 {
			if !errors.Is(err, ErrRingFull) {
				t.Fatal(err)
			}
			if st, _, _, _, _ := p.SlotState(idx); st != Written {
				t.Fatal(st)
			}
			p.Free(idx)
		} else if err != nil {
			t.Fatal(err)
		}
	}
	for i := uint32(0); i < 2; i++ {
		idx, ok := p.PopBucket(0)
		if !ok || idx != i || !bytes.Equal(p.SlotBytes(idx), []byte("abc")) {
			t.Fatal(idx, ok)
		}
		p.MarkConsumedAndFree(idx)
	}
	if stats := p.Stats(); stats.FreeSlots != 8 || stats.RingFull != 1 {
		t.Fatal(stats)
	}
}

// TestSDKRefsAndBackpressure 验证仅存储模式的对象引用与桶环背压。
// 参数：t 为测试上下文，用于断言及清理。
func TestSDKRefsAndBackpressure(t *testing.T) {
	p := testPool(t, PoolConfig{8, 8, 1, 2})
	sdk := NewDataSdk(p)
	first, err := sdk.Put(1, []byte("first"), PutOptions{StoreOnly: true})
	if err != nil {
		t.Fatal(first, err)
	}
	if unsafe.Sizeof(first) != 24 {
		t.Fatal("ObjRef ABI size")
	}
	parsed, err := ParseObjRef(first.String())
	if err != nil || parsed != first {
		t.Fatal(parsed, err)
	}
	second, err := sdk.Put(2, []byte("second"), PutOptions{StoreOnly: true})
	if err != nil {
		t.Fatal(second, err)
	}
	if _, err := sdk.Put(3, []byte("third"), PutOptions{StoreOnly: true}); !errors.Is(err, ErrRingFull) {
		t.Fatal(err)
	}
	if st := sdk.Stats(); st.FreeSlots != 6 || st.RingFull != 1 {
		t.Fatal(st)
	}
	if err := sdk.Pin(&first); err != nil {
		t.Fatal(err)
	}
	got, err := sdk.Get(&first)
	if err != nil || string(got) != "first" {
		t.Fatal(got, err)
	}
	if err := sdk.Delete(&first); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	sdk.Unpin(&first)
	if err := sdk.Set(&first, []byte("updated")); err != nil {
		t.Fatal(err)
	}
	got, err = sdk.Get(&first)
	if err != nil || string(got) != "updated" {
		t.Fatal(got, err)
	}
	var large TooLargeError
	if err := sdk.Set(&first, make([]byte, 9)); !errors.As(err, &large) {
		t.Fatal(err)
	}
	if idx, ok := p.PopBucket(0); !ok || idx != first.Slot {
		t.Fatal(idx, ok)
	}
	if err := sdk.Consume(&first); err != nil {
		t.Fatal(err)
	}
	if _, err := sdk.Get(&first); !errors.Is(err, ErrStaleRef) {
		t.Fatal(err)
	}
	if err := sdk.Delete(&second); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.PopBucket(0); ok || sdk.Stats().FreeSlots != 8 {
		t.Fatal("stale ring entry or leaked slot")
	}
	for i := 0; i < 8; i++ {
		if _, ok := p.Alloc(); !ok {
			t.Fatal("missing slot")
		}
	}
	if _, err := sdk.Put(0, nil, PutOptions{StoreOnly: true}); !errors.Is(err, ErrPoolFull) {
		t.Fatal(err)
	}
}

// TestSDKPutNotifyFailure 保证通知失败后对象仍可读，且不会占用桶环。
func TestSDKPutNotifyFailure(t *testing.T) {
	p := testPool(t, PoolConfig{8, 4, 1, 2})
	sdk := NewDataSdk(p)
	for key := uint64(1); key <= 2; key++ {
		if _, err := sdk.Put(key, nil, PutOptions{StoreOnly: true}); err != nil {
			t.Fatal(err)
		}
	}

	// 缺少应用和触发键会导致通知失败。已满的物理桶环不影响通知模式提交。
	ref, err := sdk.Put(3, []byte("ready"), PutOptions{})
	var notifyErr *NotifyError
	var apiErr *api.APIError
	if !errors.As(err, &notifyErr) || !errors.As(err, &apiErr) {
		t.Fatalf("expected a wrapped notification error, got %v", err)
	}
	if data, err := sdk.Get(&ref); err != nil || string(data) != "ready" {
		t.Fatalf("committed payload = %q, err = %v", data, err)
	}
	for key := uint64(1); key <= 2; key++ {
		idx, ok := p.PopBucket(0)
		_, _, got, _, _ := p.SlotState(idx)
		if !ok || got != key {
			t.Fatalf("bucket entry = %d, present = %v, want key %d", got, ok, key)
		}
	}
	if _, ok := p.PopBucket(0); ok {
		t.Fatal("notification object was also added to bucket ring")
	}
	if err := sdk.Consume(&ref); err != nil {
		t.Fatal(err)
	}
}

// TestSDKConcurrentPut 验证并发写入 SDK。
// 参数：t 为测试上下文，用于断言及清理。
func TestSDKConcurrentPut(t *testing.T) {
	p := testPool(t, PoolConfig{8, 2048, 1, 2048})
	sdk := NewDataSdk(p)
	const writers, count = 8, 200
	refs := make(chan ObjRef, writers*count)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < count; j++ {
				key := uint64(worker*count + j)
				var b [8]byte
				binary.LittleEndian.PutUint64(b[:], key)
				ref, err := sdk.Put(key, b[:], PutOptions{StoreOnly: true})
				if err != nil {
					t.Error(err)
					return
				}
				refs <- ref
			}
		}(i)
	}
	wg.Wait()
	close(refs)
	seen := make(map[uint32]bool)
	for r := range refs {
		if seen[r.Slot] {
			t.Fatal("duplicate live slot", r.Slot)
		}
		seen[r.Slot] = true
		b, err := sdk.Get(&r)
		if err != nil || binary.LittleEndian.Uint64(b) != r.Key {
			t.Fatal(r, err)
		}
	}
	if len(seen) != writers*count {
		t.Fatal(len(seen))
	}
	for i := 0; i < writers*count; i++ {
		idx, ok := p.PopBucket(0)
		if !ok {
			t.Fatal("lost ring entry")
		}
		p.MarkConsumedAndFree(idx)
	}
	if p.Stats().FreeSlots != 2048 {
		t.Fatal(p.Stats())
	}
}

// TestMPMC 验证环支持多个并发生产者和消费者。
// 参数：t 为测试上下文，用于断言及清理。
func TestMPMC(t *testing.T) {
	p := testPool(t, PoolConfig{8, 256, 1, 128})
	const workers, count = 4, 10000
	const total = workers * count
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var consumed atomic.Uint32
	seen := make([]atomic.Uint32, total)
	fail := func(err error) {
		t.Error(err)
		cancel()
	}
	for w := 0; w < workers; w++ {
		wg.Add(2)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < count && ctx.Err() == nil; j++ {
				key := uint64(worker*count + j)
				var b [8]byte
				binary.LittleEndian.PutUint64(b[:], key)
				var idx uint32
				for {
					var ok bool
					if idx, ok = p.Alloc(); ok {
						break
					}
					if ctx.Err() != nil {
						return
					}
					runtime.Gosched()
				}
				if err := p.Write(idx, key, 0, b[:]); err != nil {
					fail(err)
					return
				}
				for {
					err := p.PushBucket(0, idx)
					if err == nil {
						break
					}
					if !errors.Is(err, ErrRingFull) {
						fail(err)
						return
					}
					if ctx.Err() != nil {
						p.Free(idx)
						return
					}
					runtime.Gosched()
				}
			}
		}(w)
		go func() {
			defer wg.Done()
			for consumed.Load() < total && ctx.Err() == nil {
				idx, ok := p.PopBucket(0)
				if !ok {
					runtime.Gosched()
					continue
				}
				b := p.SlotBytes(idx)
				if len(b) != 8 {
					fail(fmt.Errorf("bad payload length %d", len(b)))
					return
				}
				key := binary.LittleEndian.Uint64(b)
				if key >= total || seen[key].Add(1) != 1 {
					fail(fmt.Errorf("bad or duplicate key %d", key))
					return
				}
				p.MarkConsumedAndFree(idx)
				consumed.Add(1)
			}
		}()
	}
	wg.Wait()
	if consumed.Load() != total || p.Stats().FreeSlots != 256 {
		t.Fatal(consumed.Load(), p.Stats(), ctx.Err())
	}
}
