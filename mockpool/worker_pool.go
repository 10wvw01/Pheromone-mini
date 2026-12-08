package mockpool

import (
	"errors"
	"sync"

	"triggerEngine/internal/contract"
)

// WorkerPool is the mock adapter for one of four independent third-party
// pools. It is separate from the legacy process-wide queue in pool.go.
type WorkerPool struct {
	mu     sync.Mutex
	idle   int
	closed bool
	jobs   chan func()
	wg     sync.WaitGroup
}

func NewWorkerPool(workers int) *WorkerPool {
	if workers <= 0 {
		panic("worker count must be positive")
	}
	p := &WorkerPool{idle: workers, jobs: make(chan func(), workers)}
	for range workers {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			for job := range p.jobs {
				job()
				p.mu.Lock()
				p.idle++
				p.mu.Unlock()
			}
		}()
	}
	return p
}

func (p *WorkerPool) IdleWorkers() (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return 0, errors.New("pool closed")
	}
	return p.idle, nil
}

func (p *WorkerPool) TryEnqueue(task contract.TaskEnvelope, run func()) contract.EnqueueResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || run == nil {
		return contract.EnqueueError
	}
	if p.idle == 0 {
		return contract.EnqueueNoCapacity
	}
	p.idle--
	p.jobs <- run
	return contract.EnqueueAccepted
}

func (p *WorkerPool) Close() {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.jobs)
	}
	p.mu.Unlock()
	p.wg.Wait()
}
