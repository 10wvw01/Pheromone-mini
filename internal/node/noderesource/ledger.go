package noderesource

import (
	"errors"
	"sort"
	"sync"
	"triggerEngine/internal/node/taskstate"
	"triggerEngine/internal/platform/timing"
	"triggerEngine/internal/resource"
	c "triggerEngine/pkg/contract"
)

type process struct {
	snap     c.Snapshot
	last     int64
	active   map[string]*taskstate.Record
	offline  bool
	draining bool
}
type Ledger struct {
	now     func() int64
	mu      sync.Mutex
	epoch   string
	procs   map[string]*process
	tasks   map[string]*taskstate.Record
	history []string
	policy  resource.Policy
}

func New(p resource.Policy) *Ledger {
	return NewWithClock(p, timing.Now)
}

// NewWithClock uses the same monotonic nanosecond clock for samples and leases.
func NewWithClock(p resource.Policy, now func() int64) *Ledger {
	return &Ledger{now: now, epoch: c.ID(), procs: map[string]*process{}, tasks: map[string]*taskstate.Record{}, policy: p}
}
func (l *Ledger) Register(runtime string) c.RuntimeIdentity {
	l.mu.Lock()
	defer l.mu.Unlock()
	if p := l.procs[runtime]; p != nil && !p.offline {
		return p.snap.RuntimeIdentity
	}
	id := c.RuntimeIdentity{SchedulerEpoch: l.epoch, RuntimeID: runtime, ProcessID: c.ID()}
	l.procs[runtime] = &process{snap: c.Snapshot{RuntimeIdentity: id}, last: l.now(), active: map[string]*taskstate.Record{}}
	return id
}
func (l *Ledger) finish(r *taskstate.Record, reason string) {
	if !r.Done() {
		r.State = "FAILED"
		r.Reason = reason
		r.Finished = l.now()
	}
	if p := l.procs[r.Task.Target.RuntimeID]; p != nil {
		delete(p.active, r.Task.TaskID)
	}
	l.history = append(l.history, r.Task.TaskID)
}
func (l *Ledger) Report(s c.Snapshot) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	p := l.procs[s.RuntimeID]
	now := l.now()
	if p == nil || p.offline || p.snap.RuntimeIdentity != s.RuntimeIdentity {
		return errors.New("INVALID_EPOCH")
	}
	if now-p.last > 1e9 {
		return errors.New("INVALID_EPOCH")
	}
	if s.Sequence <= p.snap.Sequence || s.At < p.snap.At || s.At <= 0 || s.At > now || now-s.At > 2e8 {
		return errors.New("STALE_RESOURCE")
	}
	for _, x := range s.Active {
		if r := p.active[x.Task.TaskID]; r != nil && x.Task.Target == s.RuntimeIdentity && x.ValidAck() {
			r.Reflected = true
			if r.Merge(x, now) && r.Done() {
				l.finish(r, "")
			}
		}
	}
	s.Active = nil
	p.snap = s
	p.last = now
	return nil
}
func (l *Ledger) view(p *process, now int64) c.ProcessResourceView {
	s := p.snap
	v := c.ProcessResourceView{Snapshot: s, State: "READY"}
	if p.offline || now-p.last > 1e9 {
		v.State = "OFFLINE"
	} else if p.draining {
		v.State = "DRAINING"
	} else if s.At == 0 || now-s.At > 2e8 {
		v.State = "STALE"
	}
	v.Used.Queue = 0
	for _, r := range p.active {
		n := r.Task.Definition.Resource.Need()
		if r.State == "RUNNING" || r.State == "PREPARING" {
			n.Queue = 0
		}
		if !r.Reflected {
			resource.Add(&v.Pending, n)
		} else {
			resource.Add(&v.Committed, n)
			v.Used.Queue += n.Queue
		}
	}
	v.Available = l.policy.Available(v.Limit, v.Used, v.Committed, v.Pending)
	return v
}
func (l *Ledger) Views() (out []c.ProcessResourceView) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, p := range l.procs {
		out = append(out, l.view(p, l.now()))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ProcessID < out[j].ProcessID })
	return
}
func (l *Ledger) Start(t c.TaskInstance) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.tasks[t.TaskID] != nil {
		return false
	}
	l.tasks[t.TaskID] = &taskstate.Record{DispatchResult: c.DispatchResult{Task: t, State: "CREATED"}}
	return true
}
func (l *Ledger) Mark(id, state, why string, decision []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := l.tasks[id]
	if r == nil || r.Done() || r.Accepted {
		return
	}
	if decision != nil {
		r.Decision = decision
	}
	if state == "FAILED" {
		l.finish(r, why)
	} else {
		r.State = state
		r.Reason = why
	}
}
func (l *Ledger) Reserve(t *c.TaskInstance, id c.RuntimeIdentity) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	p := l.procs[id.RuntimeID]
	r := l.tasks[t.TaskID]
	if p == nil || r == nil || r.State != "SCHEDULING" || p.snap.RuntimeIdentity != id {
		return false
	}
	v := l.view(p, l.now())
	if v.State != "READY" || !v.Available.Fits(t.Definition.Resource.Need()) || v.Platform != t.Artifact.Platform {
		return false
	}
	p.active[t.TaskID] = r
	t.Target = id
	t.T[11] = timing.Stamp()

	r.Task = *t
	r.State = "DISPATCHING"
	return true
}
func (l *Ledger) Update(x c.DispatchResult) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := l.tasks[x.Task.TaskID]
	if r != nil && r.Merge(x, l.now()) && r.Done() {
		l.finish(r, "")
	}
}
func (l *Ledger) Tasks(session, id string) (out []taskstate.Record) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if id != "" {
		if r := l.tasks[id]; r != nil {
			return []taskstate.Record{*r}
		}
		return
	}
	for _, r := range l.tasks {
		if r.Task.AppName == session {
			out = append(out, *r)
		}
	}
	return
}
func (l *Ledger) Sweep() (unknown []c.TaskInstance) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	for k, p := range l.procs {
		if now-p.last > 1e9 {
			p.offline = true
			for _, r := range p.active {
				l.finish(r, "OFFLINE")
			}
			if now-p.last > 60e9 {
				delete(l.procs, k)
			}
		} else {
			for _, r := range p.active {
				if r.State == "DISPATCH_UNKNOWN" {
					unknown = append(unknown, r.Task)
				}
			}
		}
	}
	for len(l.history) > 0 && (len(l.history) > 10000 || now-l.tasks[l.history[0]].Finished > 600e9) {
		delete(l.tasks, l.history[0])
		l.history = l.history[1:]
	}
	return
}

// Retire stops admission before termination. Unregister settles outstanding work.
func (l *Ledger) Retire(id c.RuntimeIdentity, exit bool) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	p := l.procs[id.RuntimeID]
	if p == nil || p.snap.RuntimeIdentity != id {
		return false
	}
	if p.offline {
		return false
	}
	p.draining = true
	if exit {
		p.offline = true
		for _, r := range p.active {
			l.finish(r, "UNREGISTERED")
		}
	}
	return true
}

// Outcome also covers acceptance by independent state or snapshot reports.
func (l *Ledger) Outcome(id string) (bool, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := l.tasks[id]
	if r == nil {
		return false, true
	}
	return r.Accepted, r.Accepted || r.Done()
}
func (l *Ledger) Epoch() string { return l.epoch }
func (l *Ledger) Retry(t c.TaskInstance) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := l.tasks[t.TaskID]
	if r == nil || r.Task.Target != t.Target || r.Accepted || r.Done() {
		return false
	}
	delete(l.procs[t.Target.RuntimeID].active, t.TaskID)
	r.State = "SCHEDULING"
	r.Task.Target = c.RuntimeIdentity{}
	return true
}
