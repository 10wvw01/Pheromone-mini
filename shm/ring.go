package shm

import "sync/atomic"

// Ring is a thin value wrapper over shared bytes. All published indices
// and sequence counters live in the region, not in the Go heap.
type Ring struct {
	b   []byte
	cap uint64
}

// newRing 从共享内存视图构造环。
// 参数：b 为待访问的共享区或编码缓冲区；capacity 为允许容纳的最大条目数。
// 返回：Ring 值。
func newRing(b []byte, capacity uint32) Ring {
	return Ring{b: b[:64+int(capacity)*16], cap: uint64(capacity)}
}

// init 初始化环的位置和单元序号。
func (r Ring) init() {
	for i := uint64(0); i < r.cap; i++ {
		store64(r.b, 64+int(i)*16, i)
	}
}

// enqueue 按单元序号竞争一个生产位置并发布值。
// 参数：value 为该操作所述的数值。
// 返回：成功占用位置并发布条目时为 true；环满返回 false。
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
// dequeue 取出符合条件的环条目并释放其位置。
// 参数：accept 为测试环队首是否应被本次取出操作消费的可选回调。
// 返回：环中的有效值及是否取到。
func (r Ring) dequeue(accept func(uint64) bool) (uint64, bool) {
	for {
		pos := load64(r.b, 0)
		off := 64 + int(pos&(r.cap-1))*16
		dif := int64(load64(r.b, off) - (pos + 1))
		if dif == 0 {
			// 由调用者判断是否消费当前队首；发现队首已变化时重新读取。
			if accept != nil && !accept(load64(r.b, off+8)) {
				if load64(r.b, 0) == pos {
					return 0, false
				}
				continue
			}
			if atomic.CompareAndSwapUint64(u64(r.b, 0), pos, pos+1) {
				// 取得当前值后推进单元序号，允许后续一轮的生产者复用该单元。
				value := load64(r.b, off+8)
				store64(r.b, off, pos+r.cap)
				return value, true
			}
		} else if dif < 0 {
			return 0, false
		}
	}
}
