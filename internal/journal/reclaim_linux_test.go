//go:build linux

package journal

import (
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestReclaimOnlyTerminalAndOldCopyFirst(t *testing.T) {
	name := fmt.Sprintf("/f4_gc_%d_%d", os.Getpid(), time.Now().UnixNano())
	j, err := OpenOrCreate(name, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = j.Close(); _ = j.Unlink() }()
	a, _, err := j.Create(Task{TaskID: "finished"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = j.CompareAndSwap(a, Failed, nil)
	if err != nil {
		t.Fatal(err)
	}
	live, _, err := j.Create(Task{TaskID: "live"})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := j.Reclaim(time.Now().Add(-time.Hour)); err != nil || n != 0 {
		t.Fatalf("premature reclaim %d %v", n, err)
	}
	// Simulate process death between clearing the two slots.
	if err := j.region.WithLock(func(mem []byte) error {
		r, active, ok, err := readPair(mem, 0)
		if err != nil || !ok || r.State != Failed {
			return fmt.Errorf("unexpected terminal pair: %+v %v", r, err)
		}
		atomic.StoreUint32((*uint32)(unsafe.Pointer(&mem[j.pairOffset(0, 1-active)])), slotEmpty)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if r, err := j.Get("finished"); err != nil || r.State != Failed {
		t.Fatalf("terminal state resurrected: %+v %v", r, err)
	}
	if n, err := j.Reclaim(time.Now()); err != nil || n != 1 {
		t.Fatalf("reclaim %d %v", n, err)
	}
	if _, err := j.Get("finished"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatal(err)
	}
	if r, err := j.Get("live"); err != nil || r.Version != live.Version {
		t.Fatalf("live state removed %+v %v", r, err)
	}
	if _, created, err := j.Create(Task{TaskID: "new"}); err != nil || !created {
		t.Fatalf("slot not reusable %v %v", created, err)
	}
}
