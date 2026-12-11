package shm

import "sync/atomic"

// Ring is a thin value wrapper over shared bytes. All published indices
// and sequence counters live in the region, not in the Go heap.
type Ring struct {
	b   []byte
	cap uint64
}

func newRing(b []byte, capacity uint32) Ring {
	return Ring{b: b[:64+int(capacity)*16], cap: uint64(capacity)}
}

func (r Ring) init() {
	for i := uint64(0); i < r.cap; i++ {
		store64(r.b, 64+int(i)*16, i)
	}
}

func (r Ring) enqueue(value uint64) bool {
	for {
		pos := load64(r.b, 8)
		off := 64 + int(pos&(r.cap-1))*16
		dif := int64(load64(r.b, off) - pos)
		if dif == 0 {
			if atomic.CompareAndSwapUint64(u64(r.b, 8), pos, pos+1) {
				store64(r.b, off+8, value)
				store64(r.b, off, pos+1)
				return true
			}
		} else if dif < 0 {
			return false
		}
	}
}

// accept is optional and may reject the current head without consuming it.
// It is used only to remove stale generation entries after deletion.
func (r Ring) dequeue(accept func(uint64) bool) (uint64, bool) {
	for {
		pos := load64(r.b, 0)
		off := 64 + int(pos&(r.cap-1))*16
		dif := int64(load64(r.b, off) - (pos + 1))
		if dif == 0 {
			if accept != nil && !accept(load64(r.b, off+8)) {
				if load64(r.b, 0) == pos {
					return 0, false
				}
				continue
			}
			if atomic.CompareAndSwapUint64(u64(r.b, 0), pos, pos+1) {
				value := load64(r.b, off+8)
				store64(r.b, off, pos+r.cap)
				return value, true
			}
		} else if dif < 0 {
			return 0, false
		}
	}
}
