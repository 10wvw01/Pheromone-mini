package resource

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"triggerEngine/internal/timing"
)

// TestSnapshotUpdatesOnlyOnCommittedSamples 验证只有样本提交后才触发快照更新通知。
// 参数：t 为测试上下文，用于断言及清理。
func TestSnapshotUpdatesOnlyOnCommittedSamples(t *testing.T) {
	linux := NewLinux(timing.System{}, nil)
	ctx := t.Context()
	updates, err := linux.SubscribeSnapshotUpdates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-updates:
		t.Fatal("uninitialized cache provided a snapshot")
	default:
	}
	fresh := Snapshot{
		CPUAvailable: 2, MemoryAvailable: 32 << 20,
		CPUResourceDomainIDs: []string{"cpu"}, MemoryResourceDomainIDs: []string{"memory"},
		SampledAtMonotonicRawNS: 123,
	}
	load := func(refresh bool, err error) {
		t.Helper()
		_, _, e := linux.base.load(ctx, linux.clock, refresh, func() (Snapshot, time.Time, error) {
			return fresh, linux.clock.Now(), err
		})
		if !errors.Is(e, err) {
			t.Fatalf("sample load error = %v, want %v", e, err)
		}
	}
	load(true, nil)
	first := <-updates
	if first.Sequence != 1 || first.SampledAtMonotonicRawNS != 123 || first.Snapshot.CPUAvailable != fresh.CPUAvailable {
		t.Fatalf("initial committed snapshot = %+v", first)
	}
	load(false, nil)
	load(true, errors.New("sample failed"))
	select {
	case update := <-updates:
		t.Fatalf("cache hit or failed sample published %+v", update)
	default:
	}
	cached, err := linux.SubscribeSnapshotUpdates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if second := <-cached; !reflect.DeepEqual(second, first) {
		t.Fatalf("subscription initial snapshot = %+v, want %+v", second, first)
	}
	load(true, nil)
	load(true, nil)
	if latest := <-updates; latest.Sequence != 3 {
		t.Fatalf("slow observer lost latest commit: %+v", latest)
	}
}
