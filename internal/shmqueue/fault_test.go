//go:build linux

package shmqueue

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
)

// CrashWriteHold is a test-only fault injector: publish an interrupted producer state,
// print READY_FOR_KILL, and hold the process lock until the parent kills this process.
func (q *Queue) CrashWriteHold(payload []byte, stage string) error {
	if err := q.lock(); err != nil {
		return err
	}
	tail, head := q.tail(), q.head()
	if tail-head >= uint64(q.capacity) {
		return errors.New("queue full")
	}
	off := q.slotOffset(tail)
	q.setSlotState(off, slotWriting)
	binary.LittleEndian.PutUint32(q.mem[off+4:off+8], uint32(len(payload)))
	q.setSlotSeq(off, tail+1)
	copy(q.mem[off+slotHeaderBytes:off+slotHeaderBytes+len(payload)], payload)
	if stage == "ready" {
		q.setSlotState(off, slotReady)
	}
	fmt.Fprintln(os.Stdout, "READY_FOR_KILL")
	select {}
}

// CrashReadHold simulates a consumer killed after leasing a message but before pop commit.
func (q *Queue) CrashReadHold() error {
	if err := q.lock(); err != nil {
		return err
	}
	head, tail := q.head(), q.tail()
	if head == tail {
		return ErrEmpty
	}
	off := q.slotOffset(head)
	if q.slotState(off) != slotReady {
		return errors.New("expected READY")
	}
	q.clearSlotLease(off)
	q.setSlotState(off, slotLeased)
	fmt.Fprintln(os.Stdout, "READY_FOR_KILL")
	select {}
}

func (q *Queue) DebugCounters() (head, tail uint64) { return q.head(), q.tail() }
