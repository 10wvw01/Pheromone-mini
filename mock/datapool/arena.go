package datapool

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"golang.org/x/sys/unix"
	"sort"
	"sync"
	"time"
	"triggerEngine/mock/ipc"
	c "triggerEngine/pkg/contract"
	a "triggerEngine/pkg/taskapi"
)

const HeaderSize = 64

type block struct{ off, n int }
type meta struct {
	block
	ref    a.ObjRef
	size   int
	until  time.Time
	owners map[string]int64
}

// One arena per App. mu covers the index, free list and all mmap access.
type Arena struct {
	mu                       sync.Mutex
	data                     []byte
	free                     []block
	index                    map[string]*meta
	epoch                    string
	ttl                      time.Duration
	used, reclaimed, expired int
}

func Open(capacity int, ttl time.Duration) (*Arena, error) {
	if capacity < HeaderSize+8 {
		return nil, errors.New("invalid capacity")
	}
	fd, e := unix.MemfdCreate("pheromone-arena", unix.MFD_CLOEXEC)
	if e != nil {
		return nil, e
	}
	defer unix.Close(fd)
	if e = unix.Ftruncate(fd, int64(capacity)); e != nil {
		return nil, e
	}
	b, e := unix.Mmap(fd, 0, capacity, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if e != nil {
		return nil, e
	}
	epoch := c.ID()
	raw, _ := hex.DecodeString(epoch)
	le := binary.LittleEndian
	copy(b, "PM150SHM")
	le.PutUint32(b[8:], 1)
	le.PutUint32(b[12:], HeaderSize)
	le.PutUint64(b[16:], uint64(capacity))
	copy(b[32:], raw)
	le.PutUint64(b[48:], uint64(time.Now().UnixNano()))
	return &Arena{data: b, free: []block{{HeaderSize, capacity - HeaderSize}}, epoch: epoch, index: map[string]*meta{}, ttl: ttl}, nil
}
func (r *Arena) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e := unix.Munmap(r.data)
	r.data = nil
	r.free = nil
	clear(r.index)
	return e
}
func (r *Arena) account(n int) {
	r.used += n
	binary.LittleEndian.PutUint64(r.data[24:], uint64(r.used))
}
func (r *Arena) Store(typ string, b []byte) (a.ObjRef, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(b) == 0 {
		return a.ObjRef{}, errors.New("INVALID_OBJECT")
	}
	n := (len(b) + 7) &^ 7
	for i, v := range r.free {
		if v.n < n {
			continue
		}
		ref := a.ObjRef{ID: r.epoch + c.ID(), Type: typ}
		copy(r.data[v.off:v.off+n], b)
		r.free[i] = block{v.off + n, v.n - n}
		if v.n == n {
			r.free = append(r.free[:i], r.free[i+1:]...)
		}
		r.index[ref.ID] = &meta{block{v.off, n}, ref, len(b), time.Now().Add(r.ttl), map[string]int64{"EVENT/" + ref.ID: 0}}
		r.account(n)
		return ref, nil
	}
	return a.ObjRef{}, errors.New("POOL_FULL")
}
func (r *Arena) lookup(ref a.ObjRef) (*meta, error) {
	if _, e := hex.DecodeString(ref.ID); len(ref.ID) != 64 || e != nil || ref.Type == "" {
		return nil, errors.New("INVALID_OBJREF")
	}
	if ref.ID[:32] != r.epoch {
		return nil, errors.New("OBJECT_EXPIRED")
	}
	m := r.index[ref.ID]
	if m == nil {
		return nil, errors.New("OBJECT_NOT_FOUND")
	}
	if m.ref.Type != ref.Type {
		return nil, errors.New("OBJECT_TYPE_MISMATCH")
	}
	return m, nil
}
func (r *Arena) Read(ref a.ObjRef) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, e := r.lookup(ref)
	if e != nil {
		return nil, e
	}
	if m.off < HeaderSize || m.size > len(r.data)-m.off {
		return nil, errors.New("INVALID_BOUNDS")
	}
	m.until = time.Now().Add(r.ttl)
	return append([]byte(nil), r.data[m.off:m.off+m.size]...), nil
}
func (r *Arena) Owner(o ipc.Owner, retain bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, e := r.lookup(o.Ref)
	if e != nil {
		return e
	}
	k := o.Kind + "/" + o.ID
	if retain {
		if o.Until <= time.Now().UnixNano() {
			return errors.New("INVALID_LEASE")
		}
		m.owners[k] = max(m.owners[k], o.Until)
	} else {
		delete(m.owners, k)
	}
	return nil
}
func (r *Arena) Reap(now time.Time) (used, count, owners, largest, reclaimed, expired int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, m := range r.index {
		for k, until := range m.owners {
			if until != 0 && until <= now.UnixNano() {
				delete(m.owners, k)
				r.expired++
			}
		}
		owners += len(m.owners)
		if len(m.owners) == 0 && !now.Before(m.until) {
			clear(r.data[m.off : m.off+m.n])
			r.free = append(r.free, m.block)
			r.account(-m.n)
			delete(r.index, id)
			r.reclaimed++
		}
	}
	sort.Slice(r.free, func(i, j int) bool { return r.free[i].off < r.free[j].off })
	merged := r.free[:0]
	for _, b := range r.free {
		j := len(merged) - 1
		if j >= 0 && merged[j].off+merged[j].n == b.off {
			merged[j].n += b.n
		} else {
			merged = append(merged, b)
		}
		largest = max(largest, merged[len(merged)-1].n)
	}
	r.free = merged
	return r.used, len(r.index), owners, largest, r.reclaimed, r.expired
}

// Header is a copy of the mapped arena metadata. It contains no mmap slices.
type Header struct {
	Magic, Epoch   string
	Version        uint32
	Capacity, Used uint64
}

func (r *Arena) Header() Header {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.data) < HeaderSize {
		return Header{}
	}
	b, le := r.data, binary.LittleEndian
	return Header{Magic: string(b[:8]), Epoch: hex.EncodeToString(b[32:48]), Version: le.Uint32(b[8:]), Capacity: le.Uint64(b[16:]), Used: le.Uint64(b[24:])}
}
