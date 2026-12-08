package local

import (
	"errors"
	"sort"
	"sync"

	"triggerEngine/internal/contract"
)

var ErrNoCapacity = errors.New("all four pools have no available worker")
var ErrPool = errors.New("pool enqueue failed")
var ErrPoolQuery = errors.New("pool idle query failed")

// Pool is an adapter contract, not the third-party SDK ABI. TryEnqueue
// atomically reserves a worker, takes a copy of task and schedules run once,
// asynchronously, only on Accepted. The callback may wait for admission.
type Pool interface {
	IdleWorkers() (int, error)
	TryEnqueue(task contract.TaskEnvelope, run func()) contract.EnqueueResult
}

type poolRouter struct {
	pools [4]Pool
	mu    sync.Mutex
	next  int
}

func (p *poolRouter) idle() ([4]int, error) {
	var idle [4]int
	for i, pool := range p.pools {
		n, err := pool.IdleWorkers()
		if err != nil || n < 0 || n > 65536 {
			return idle, ErrPoolQuery
		}
		idle[i] = n
	}
	return idle, nil
}

func (p *poolRouter) enqueue(task contract.TaskEnvelope, run func()) (int, error) {
	// Serialize selection and the atomic enqueue, but not execution.
	p.mu.Lock()
	defer p.mu.Unlock()
	var tried [4]bool
	for range 4 {
		idle, err := p.idle()
		if err != nil {
			return -1, err
		}
		ids := []int{0, 1, 2, 3}
		sort.SliceStable(ids, func(i, j int) bool {
			a, b := ids[i], ids[j]
			if idle[a] != idle[b] {
				return idle[a] > idle[b]
			}
			return (a-p.next+4)%4 < (b-p.next+4)%4
		})
		selected := -1
		for _, id := range ids {
			if !tried[id] && idle[id] > 0 {
				selected = id
				break
			}
		}
		if selected < 0 {
			return -1, ErrNoCapacity
		}
		tried[selected] = true
		switch p.pools[selected].TryEnqueue(task, run) {
		case contract.EnqueueAccepted:
			p.next = (selected + 1) % 4
			return selected, nil
		case contract.EnqueueNoCapacity:
			continue
		default:
			return -1, ErrPool
		}
	}
	return -1, ErrNoCapacity
}
