package manager

import (
	"context"
	"log"
	"sync"
	"time"
	"triggerEngine/internal/platform/timing"
	"triggerEngine/internal/resource"
	c "triggerEngine/pkg/contract"
)

type Probe interface{ Sample() (c.Snapshot, error) }
type NodeClient interface {
	Register(context.Context, string) (c.RuntimeIdentity, error)
	Report(context.Context, c.Snapshot) error
}
type Queue interface {
	Offer(string) bool
	Take(context.Context) (string, bool)
}
type Runtime struct {
	mu                sync.Mutex
	Updates           chan c.DispatchResult
	Q                 Queue
	Workers, Capacity int
	Policy            resource.Policy
	Probe             Probe
	Client            NodeClient
	snap              c.Snapshot
	active            map[string]c.DispatchResult
	history           map[string]c.DispatchResult
	ready             bool
}

func (r *Runtime) Ready() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ready && timing.Now()-r.snap.At <= 2e8
}
func (r *Runtime) Get(id string) (c.DispatchResult, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lookup(id)
}
func (r *Runtime) lookup(id string) (c.DispatchResult, bool) {
	x, ok := r.active[id]
	if !ok {
		x, ok = r.history[id]
	}
	return x, ok
}
func (r *Runtime) Receive(t c.TaskInstance, resolve bool) c.DispatchResult {
	t.T[12] = timing.Stamp()
	r.mu.Lock()
	defer r.mu.Unlock()
	x := c.DispatchResult{Task: t, Rev: 1, State: "REJECTED"}
	if t.Target != r.snap.RuntimeIdentity || t.Target.ProcessID == "" {
		x.Reason = "INVALID_EPOCH"
		return x
	}
	if old, ok := r.lookup(t.TaskID); ok {
		if old.Task.Target != t.Target || old.Task.AppName != t.AppName || old.Task.PID != t.PID || old.Task.Ref != t.Ref || old.Task.Definition != t.Definition || old.Task.Artifact != t.Artifact {
			x.Reason = "TASK_ID_CONFLICT"
			return x
		}
		return old
	}
	if len(r.active) >= 2048 || len(r.history) >= 10000 {
		x.Reason = "SCHEDULER_OVERLOADED"
		return x
	}
	var used c.Budget
	for _, a := range r.active {
		if !a.Done() {
			resource.Add(&used, a.Task.Definition.Resource.Need())
			if a.State != "QUEUED" {
				used.Queue--
			}
		}
	}
	u := r.snap.Used
	u.Queue = used.Queue
	available := r.Policy.Available(r.snap.Limit, u, used, c.Budget{})
	n := t.Definition.Resource.Need()
	now := timing.Now()
	switch {
	case resolve || now > t.Deadline:
		x.Reason = "REQUEST_EXPIRED"
	case !r.ready || now-r.snap.At > 2e8:
		x.Reason = "STALE_RESOURCE"
	case t.Artifact.Platform != c.Local() || n.CPU <= 0 || n.Memory <= 0:
		x.Reason = "INVALID_ARGUMENT"
	case available.Queue == 0:
		x.Reason = "QUEUE_FULL"
	case !available.Fits(n):
		x.Reason = "NO_RESOURCE"
	default:
		x.Task.T[13] = timing.Stamp()
		if r.Q.Offer(t.TaskID) {
			x.Task.T[14] = timing.Stamp()
			x.State = "QUEUED"
			x.Accepted = true
			r.active[t.TaskID] = x
			return x
		}
		x.Reason = "QUEUE_FULL"
	}
	x.Task.Deadline = now + 600e9
	r.history[t.TaskID] = x
	return x
}
func (r *Runtime) Claim(ctx context.Context, w int) (c.TaskInstance, bool) {
	id, ok := r.Q.Take(ctx)
	if !ok {
		return c.TaskInstance{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	x := r.active[id]
	x.Task.T[15] = timing.Stamp()
	x.Task.WorkerID = w
	x.State = "PREPARING"
	x.Rev++
	r.active[id] = x
	select {
	case r.Updates <- x:
	default:
	}
	return x.Task, true
}
func (r *Runtime) Change(t c.TaskInstance, state, why string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	x, ok := r.active[t.TaskID]
	if !ok || x.Done() {
		return
	}
	x.Task = t
	x.State = state
	x.Reason = why
	x.Rev++
	r.active[t.TaskID] = x
	select {
	case r.Updates <- x:
	default:
	}
}
func (r *Runtime) Run(ctx context.Context) {
	runtime := c.ID()
	r.mu.Lock()
	r.active = map[string]c.DispatchResult{}
	r.history = map[string]c.DispatchResult{}
	r.mu.Unlock()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var id c.RuntimeIdentity
	var seq uint64
	for {
		select {
		case <-ctx.Done():
			r.drain()
			return
		case <-tick.C:
		}
		s, e := r.Probe.Sample()
		if e != nil {
			r.mu.Lock()
			r.ready = false
			r.mu.Unlock()
			continue
		}
		if id.ProcessID == "" {
			id, e = r.Client.Register(ctx, runtime)
			if e != nil {
				log.Print(e)
				continue
			}
		}
		seq++
		s.Sequence = seq
		s.RuntimeIdentity = id
		s.Platform = c.Local()
		s.Workers = r.Workers
		s.Limit.Queue = int64(r.Capacity)
		r.mu.Lock()
		for k, x := range r.history {
			if x.Task.Deadline < s.At {
				delete(r.history, k)
			}
		}
		for _, x := range r.active {
			if x.Task.Target == id {
				s.Active = append(s.Active, x)
			} else if !x.Done() {
				s.Limit.CPU = 0
				s.Limit.Memory = 0
			} else {
				delete(r.active, x.Task.TaskID)
			}
			if x.State == "QUEUED" {
				s.Used.Queue++
			} else if !x.Done() {
				s.Busy++
			}
		}
		r.snap = s
		r.snap.Active = nil
		r.ready = r.ready && s.Limit.CPU > 0 && s.Limit.Memory > 0
		r.mu.Unlock()
		e = r.Client.Report(ctx, s)
		r.mu.Lock()
		if e != nil {
			r.ready = false
			id = c.RuntimeIdentity{}
		} else {
			r.ready = s.Limit.CPU > 0 && s.Limit.Memory > 0
			for _, x := range s.Active {
				if x.Done() {
					delete(r.active, x.Task.TaskID)
					x.Task.Deadline = s.At + 600e9
					r.history[x.Task.TaskID] = x
				}
			}
		}
		r.mu.Unlock()
		if e != nil {
			log.Print(e)
		}
	}
}

type Lifecycle interface {
	Retire(context.Context, c.RuntimeIdentity, bool) error
}

// Keep reporting during drain so the node can settle terminal states before unregister.
func (r *Runtime) drain() {
	r.mu.Lock()
	r.ready = false
	s := r.snap
	r.mu.Unlock()
	client, ok := r.Client.(Lifecycle)
	if !ok || s.ProcessID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Retire(ctx, s.RuntimeIdentity, false); err != nil {
		log.Print(err)
		return
	}
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for ctx.Err() == nil {
		sample, err := r.Probe.Sample()
		if err == nil {
			s.Sequence++
			s.At = sample.At
			s.Used = sample.Used
			s.Active = nil
			s.Busy = 0
			done := true
			r.mu.Lock()
			for _, x := range r.active {
				if x.Task.Target == s.RuntimeIdentity {
					s.Active = append(s.Active, x)
				}
				if !x.Done() {
					done = false
					if x.State == "QUEUED" {
						s.Used.Queue++
					} else {
						s.Busy++
					}
				}
			}
			r.mu.Unlock()
			if err = r.Client.Report(ctx, s); err == nil && done {
				break
			}
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
		}
	}
	if err := client.Retire(context.Background(), s.RuntimeIdentity, true); err != nil {
		log.Print(err)
	}
}

func (r *Runtime) Identity() c.RuntimeIdentity {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snap.RuntimeIdentity
}
