//go:build linux

package shmqueue

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
	"unsafe"
)

var (
	ErrLeased       = errors.New("queue head is leased")
	ErrLeaseExpired = errors.New("queue lease expired")
	ErrInvalidLease = errors.New("invalid queue lease token")
)

func align8(v uint32) uint32 { return (v + 7) &^ 7 }

func (q *Queue) slotLeaseUntil(off int) int64 {
	return atomic.LoadInt64((*int64)(unsafe.Pointer(&q.mem[off+16])))
}

func (q *Queue) setSlotLeaseUntil(off int, v int64) {
	atomic.StoreInt64((*int64)(unsafe.Pointer(&q.mem[off+16])), v)
}

func (q *Queue) clearSlotLease(off int) {
	q.setSlotLeaseUntil(off, 0)
	clear(q.mem[off+24 : off+40])
}

// LeaseToken identifies one consumer delivery attempt. Generate a fresh token per lease.
type LeaseToken [16]byte

func NewLeaseToken() (LeaseToken, error) {
	var token LeaseToken
	_, err := rand.Read(token[:])
	return token, err
}

type MessageLease struct {
	Sequence   uint64
	Payload    []byte
	LeaseUntil time.Time
}

func tokenIsZero(token LeaseToken) bool {
	var zero LeaseToken
	return token == zero
}

// Lease marks the current head message as leased without removing it. If the
// consumer dies, the message becomes READY again after ttl expires.
func (q *Queue) Lease(token LeaseToken, ttl time.Duration) (MessageLease, error) {
	var lease MessageLease
	if tokenIsZero(token) || ttl <= 0 {
		return lease, ErrInvalidLease
	}
	err := q.withLock(func() error {
		if err := q.recoverLocked(); err != nil {
			return err
		}
		head, tail := q.head(), q.tail()
		if head == tail {
			return ErrEmpty
		}
		off := q.slotOffset(head)
		state := q.slotState(off)
		if state == slotLeased {
			return ErrLeased
		}
		if state != slotReady {
			return fmt.Errorf("head slot is not READY: state=%d", state)
		}
		n := binary.LittleEndian.Uint32(q.mem[off+4 : off+8])
		if n > q.maxBytes {
			return fmt.Errorf("invalid payload length %d", n)
		}
		until := time.Now().Add(ttl)
		copy(q.mem[off+24:off+40], token[:])
		q.setSlotLeaseUntil(off, until.UnixNano())
		q.setSlotState(off, slotLeased)
		lease = MessageLease{Sequence: head + 1, Payload: append([]byte(nil), q.mem[off+slotHeaderBytes:off+slotHeaderBytes+int(n)]...), LeaseUntil: until}
		return nil
	})
	return lease, err
}

func (q *Queue) validateLeaseLocked(token LeaseToken, sequence uint64) (int, error) {
	head, tail := q.head(), q.tail()
	if head == tail || sequence != head+1 {
		return 0, ErrInvalidLease
	}
	off := q.slotOffset(head)
	if q.slotState(off) != slotLeased || !bytes.Equal(q.mem[off+24:off+40], token[:]) {
		return 0, ErrInvalidLease
	}
	if until := q.slotLeaseUntil(off); until == 0 || until <= time.Now().UnixNano() {
		q.setSlotState(off, slotReady)
		q.clearSlotLease(off)
		q.incRecoveries()
		return 0, ErrLeaseExpired
	}
	return off, nil
}

// Ack removes the leased head message. ACK is accepted only for the matching,
// unexpired lease token and sequence.
func (q *Queue) Ack(token LeaseToken, sequence uint64) error {
	if tokenIsZero(token) {
		return ErrInvalidLease
	}
	return q.withLock(func() error {
		off, err := q.validateLeaseLocked(token, sequence)
		if err != nil {
			return err
		}
		q.setHead(q.head() + 1)
		q.setSlotState(off, slotEmpty)
		q.clearSlotLease(off)
		binary.LittleEndian.PutUint32(q.mem[off+4:off+8], 0)
		return nil
	})
}

// Nack releases a matching lease without removing the message.
func (q *Queue) Nack(token LeaseToken, sequence uint64) error {
	if tokenIsZero(token) {
		return ErrInvalidLease
	}
	return q.withLock(func() error {
		off, err := q.validateLeaseLocked(token, sequence)
		if err != nil {
			return err
		}
		q.setSlotState(off, slotReady)
		q.clearSlotLease(off)
		return nil
	})
}

// RecoverExpiredLeases repairs interrupted writes and expired leases. Queue
// Process uses the result to notify watchers after a previously leased message
// becomes visible again.
func (q *Queue) RecoverExpiredLeases() (bool, error) {
	before := q.Recoveries()
	if err := q.Recover(); err != nil {
		return false, err
	}
	return q.Recoveries() > before, nil
}
