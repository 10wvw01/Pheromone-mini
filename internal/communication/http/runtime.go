package transport

import (
	"context"
	"errors"
	"log"
	"net/http"
	"sync"
	"time"
	"triggerEngine/internal/node/noderesource"
	"triggerEngine/internal/runtime/manager"
	c "triggerEngine/pkg/contract"
)

type Register struct{ RuntimeID, Endpoint string }
type Node struct {
	URL, Endpoint string
	Updates       chan c.DispatchResult
}

func (n Node) Register(ctx context.Context, id string) (x c.RuntimeIdentity, e error) {
	e = Post(ctx, n.URL+"/internal/v1/processes/register", Register{id, n.Endpoint}, &x)
	return
}
func (n Node) Report(ctx context.Context, s c.Snapshot) error {
	return Post(ctx, n.URL+"/internal/v1/processes/"+s.ProcessID+"/resources", s, nil)
}
func (n Node) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case x := <-n.Updates:
			if e := Post(ctx, n.URL+"/internal/v1/tasks/status", []c.DispatchResult{x}, nil); e != nil {
				log.Print(e)
			}
		}
	}
}

func (n Node) Retire(ctx context.Context, id c.RuntimeIdentity, exit bool) error {
	action := "drain"
	if exit {
		action = "unregister"
	}
	return Post(ctx, n.URL+"/internal/v1/processes/"+id.ProcessID+"/"+action, id, nil)
}

type Dispatcher struct{ addresses sync.Map }

func (d *Dispatcher) Dispatch(ctx context.Context, id c.RuntimeIdentity, t c.TaskInstance) (x c.DispatchResult, e error) {
	a, ok := d.addresses.Load(id)
	if !ok {
		return x, errors.New("INVALID_EPOCH")
	}
	req := c.DispatchRequest{RequestID: c.ID(), SchedulerEpoch: id.SchedulerEpoch, TargetRuntimeID: id.RuntimeID, TargetProcessID: id.ProcessID, AcceptDeadlineNS: t.Deadline, Task: t}
	var ack c.DispatchResponse
	e = Post(ctx, a.(string)+"/internal/v1/tasks/dispatch", req, &ack)
	if e == nil && (ack.RequestID != req.RequestID || ack.TaskID != t.TaskID || ack.StateRev != ack.Rev) {
		e = errors.New("DISPATCH_UNKNOWN")
	}
	x = ack.DispatchResult
	return
}
func (d *Dispatcher) Resolve(ctx context.Context, id c.RuntimeIdentity, k string) (x c.DispatchResult, e error) {
	a, ok := d.addresses.Load(id)
	if !ok {
		return x, errors.New("INVALID_EPOCH")
	}
	e = Post(ctx, a.(string)+"/internal/v1/tasks/"+k+"/resolve", id, &x)
	return
}
func (d *Dispatcher) Sweep(ctx context.Context, l *noderesource.Ledger) {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			for _, t := range l.Sweep() {
				if x, e := d.Resolve(ctx, t.Target, t.TaskID); e == nil && x.Task.TaskID == t.TaskID {
					if !x.Accepted {
						x.Task = t
					}
					l.Update(x)
				}
			}
		}
	}
}
func (d *Dispatcher) API(m *http.ServeMux, l *noderesource.Ledger) {
	for _, action := range []string{"drain", "unregister"} {
		m.HandleFunc("POST /internal/v1/processes/{id}/"+action, func(w http.ResponseWriter, r *http.Request) {
			var id c.RuntimeIdentity
			if !Decode(w, r, &id) {
				return
			}
			if id.ProcessID != r.PathValue("id") || !l.Retire(id, action == "unregister") {
				Send(w, 409, nil, errors.New("INVALID_EPOCH"))
				return
			}
			if action == "unregister" {
				d.addresses.Delete(id)
			}
			Send(w, 200, true, nil)
		})
	}
	m.HandleFunc("POST /internal/v1/processes/register", func(w http.ResponseWriter, r *http.Request) {
		var v Register
		if !Decode(w, r, &v) {
			return
		}
		if v.RuntimeID == "" || v.Endpoint == "" {
			Send(w, 400, nil, errors.New("INVALID_ARGUMENT"))
			return
		}
		id := l.Register(v.RuntimeID)
		d.addresses.Store(id, v.Endpoint)
		Send(w, 200, id, nil)
	})
	m.HandleFunc("POST /internal/v1/processes/{id}/resources", func(w http.ResponseWriter, r *http.Request) {
		var s c.Snapshot
		if !Decode(w, r, &s) {
			return
		}
		if s.ProcessID != r.PathValue("id") {
			Send(w, 400, nil, errors.New("INVALID_EPOCH"))
			return
		}
		if e := l.Report(s); e != nil {
			Send(w, 409, nil, e)
			return
		}
		Send(w, 200, s.Sequence, nil)
	})
	m.HandleFunc("POST /internal/v1/tasks/status", func(w http.ResponseWriter, r *http.Request) {
		var arr []c.DispatchResult
		if !Decode(w, r, &arr) {
			return
		}
		for _, x := range arr {
			l.Update(x)
		}
		Send(w, 200, true, nil)
	})
}
func RuntimeAPI(m *http.ServeMux, rt *manager.Runtime, q chan c.Message) {
	m.HandleFunc("POST /internal/v1/tasks/dispatch", func(w http.ResponseWriter, r *http.Request) {
		var req c.DispatchRequest
		if !Decode(w, r, &req) {
			return
		}
		t := req.Task
		if req.RequestID == "" || t.TaskID == "" || req.TargetProcessID != t.Target.ProcessID || req.TargetRuntimeID != t.Target.RuntimeID || req.SchedulerEpoch != t.Target.SchedulerEpoch || req.AcceptDeadlineNS != t.Deadline {
			Send(w, 400, nil, errors.New("INVALID_ARGUMENT"))
			return
		}
		x := rt.Receive(t, false)
		Send(w, 200, c.DispatchResponse{RequestID: req.RequestID, TaskID: t.TaskID, StateRev: x.Rev, DispatchResult: x}, nil)
	})
	m.HandleFunc("POST /internal/v1/tasks/{id}/resolve", func(w http.ResponseWriter, r *http.Request) {
		var id c.RuntimeIdentity
		if !Decode(w, r, &id) {
			return
		}
		t := c.TaskInstance{Target: id}
		t.TaskID = r.PathValue("id")
		Send(w, 200, rt.Receive(t, true), nil)
	})
	m.HandleFunc("GET /internal/v1/tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		x, ok := rt.Get(r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		Send(w, 200, x, nil)
	})
	m.HandleFunc("POST /v1/messages", func(w http.ResponseWriter, r *http.Request) {
		var x c.Message
		if !Decode(w, r, &x) {
			return
		}
		if x.SessionID == "" {
			x.SessionID = c.ID()
		}
		if x.Key == "" || x.Bucket == "" || x.Payload == nil {
			Send(w, 400, nil, errors.New("INVALID_ARGUMENT"))
			return
		}
		select {
		case q <- x:
			Send(w, 200, map[string]string{"session_id": x.SessionID}, nil)
		default:
			Send(w, 429, nil, errors.New("QUEUE_FULL"))
		}
	})
}
