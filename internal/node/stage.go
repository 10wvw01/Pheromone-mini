package node

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"triggerEngine/internal/app"
	"triggerEngine/internal/platform/config"
	"triggerEngine/internal/platform/timing"
	"triggerEngine/mock/datasdk"
	"triggerEngine/mock/ipc"
	c "triggerEngine/pkg/contract"
	api "triggerEngine/pkg/taskapi"
)

// Stager builds and retains complete batches before the subscription ACK.
type Stager struct {
	s               config.Service
	app             *app.App
	sha             map[string]string
	builders        map[string]api.MessageBuilder
	tasks, messages chan Work
	staged          sync.Map
	missed          atomic.Uint64
}

func NewStager(s config.Service, a *app.App, sha map[string]string, builders map[string]api.MessageBuilder) *Stager {
	return &Stager{s: s, app: a, sha: sha, builders: builders, tasks: make(chan Work, s.Tasks), messages: make(chan Work, s.Messages)}
}
func (n *Stager) Tasks() <-chan Work    { return n.tasks }
func (n *Stager) Messages() <-chan Work { return n.messages }
func (n *Stager) Missed() uint64        { return n.missed.Load() }

type Work struct {
	gate    <-chan struct{}
	Owner   ipc.Owner
	Task    c.TaskInstance
	Message ipc.MessageWire
}

func (n *Stager) ownership(ctx context.Context, o ipc.Owner, retain bool) error {
	if o.ID == "" {
		return nil
	}
	kind := "OBJECT_RELEASE"
	if retain {
		kind = "OBJECT_RETAIN"
	}
	e := ipc.Call(ctx, n.s, n.s.Pool, ipc.Request(kind, n.app.Name, o), nil)
	if e != nil {
		log.Printf("%s owner=%s err=%v", kind, o.ID, e)
	}
	return e
}
func (n *Stager) build(ctx context.Context, ev ipc.EventDTO, fn api.MessageBuilder) (b []byte, e error) {
	defer func() {
		if recover() != nil {
			e = errors.New("BUILDER_PANIC")
		}
	}()
	ref, pid := ev.Objs[0], *ev.Pid
	v, e := fn(api.Event{AppName: ev.AppName, Category: ev.Category, Type: ev.Type, Objs: []*api.ObjRef{&ref}, Pid: &pid}, datasdk.New(ctx, n.s, ev.AppName, pid.ProcessID))
	if e != nil {
		return nil, e
	}
	if v == nil {
		return nil, errors.New("EMPTY_MESSAGE")
	}
	var buf bytes.Buffer
	e = gob.NewEncoder(&buf).Encode(&v)
	return buf.Bytes(), e
}

// The subscription goroutine is the sole producer. Once capacity is checked,
// consumers can only increase available space until this whole batch is staged.
func (n *Stager) Stage(ctx context.Context, ev ipc.EventDTO, gate <-chan struct{}) error {
	if ev.AppName != n.app.Name || ev.Type == "" || ev.Pid == nil || ev.Pid.ProcessID == "" || len(ev.Objs) != 1 || ev.Objs[0].Type == "" || len(ev.Objs[0].ID) != 64 || !strings.HasPrefix(ev.Objs[0].ID, ev.PoolEpoch) {
		return errors.New("INVALID_EVENT")
	}
	ref := ev.Objs[0]
	var batch []Work
	q := n.tasks
	lease := time.Now().Add(time.Minute).UnixNano()
	switch ev.Category {
	case "task":
		for _, f := range n.app.Functions {
			if f.Matches(ev.Category, ev.Type) {
				t := c.TaskInstance{TaskID: c.ID(), AppName: ev.AppName, FuncName: f.Func, Ref: ref, PID: *ev.Pid, Definition: c.FunctionDefinition{SO: f.SO, Func: f.Func, Resource: f.Resource}, Artifact: c.Artifact{SHA: n.sha[f.SO], Platform: c.Local()}}
				batch = append(batch, Work{gate: gate, Task: t, Owner: ipc.Owner{Kind: "TASK", ID: t.TaskID, Ref: ref, Until: lease}})
			}
		}
	case "actor":
		q = n.messages
		for _, m := range n.app.Messages {
			if m.Matches(ev.Category, ev.Type) {
				b, e := n.build(ctx, ev, n.builders[m.Func])
				if e != nil {
					return e
				}
				w := Work{gate: gate, Message: ipc.MessageWire{MessageID: c.ID(), AppName: ev.AppName, Pid: ev.Pid, MsgGob: b, Objs: []api.ObjRef{}}}
				if *m.Attach {
					w.Message.Objs = ev.Objs
					w.Owner = ipc.Owner{Kind: "MESSAGE", ID: w.Message.MessageID, Ref: ref, Until: lease}
				}
				batch = append(batch, w)
			}
		}
	default:
		return errors.New("INVALID_CATEGORY")
	}
	if len(batch) == 0 {
		n.missed.Add(1)
		return nil
	}
	if len(batch) > cap(q)-len(q) {
		return errors.New("STAGING_FULL")
	}
	for i, w := range batch {
		if e := n.ownership(ctx, w.Owner, true); e != nil {
			for _, v := range batch[:i+1] {
				n.ownership(context.Background(), v.Owner, false)
			}
			return e
		}
	}
	for _, w := range batch {
		if w.Owner.ID != "" {
			n.staged.Store(w.Owner.ID, w.Owner)
		}
		q <- w
	}
	return nil
}
func (n *Node) worker(ctx context.Context, q <-chan Work) {
	for {
		select {
		case <-ctx.Done():
			return
		case w := <-q:
			select {
			case <-ctx.Done():
				return
			case <-w.gate:
			}
			if w.Task.TaskID != "" {
				w.Task.T[7] = timing.Now()
				n.scheduler.Schedule(ctx, w.Task)
				n.staged.Delete(w.Owner.ID)
				n.pending.Store(w.Task.TaskID, w.Owner)
			} else {
				e := n.deliver(ctx, w.Message)
				log.Printf("message=%s pid=%s result=%v", w.Message.MessageID, w.Message.Pid.ProcessID, e)
				n.staged.Delete(w.Owner.ID)
				n.ownership(ctx, w.Owner, false)
			}
		}
	}
}
func (n *Node) deliver(ctx context.Context, m ipc.MessageWire) error {
	var last error
	for i := 0; i <= n.s.Retries; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
		last = errors.New("PROCESS_OFFLINE")
		for _, v := range n.ledger.Views() {
			if v.ProcessID == m.Pid.ProcessID && v.State == "READY" {
				var ack ipc.MessageAck
				attempt, cancel := context.WithTimeout(ctx, n.s.Message)
				last = ipc.Call(attempt, n.s, n.endpoint(v.RuntimeIdentity), ipc.Request("MESSAGE_DELIVER", m.AppName, m), &ack)
				cancel()
				if last == nil && ack.ID == m.MessageID {
					if ack.OK {
						return nil
					}
					return errors.New(ack.Reason)
				}
				if last == nil {
					last = errors.New("INVALID_RESPONSE")
				}
				break
			}
		}
	}
	return last
}
func (n *Node) settle(ctx context.Context) {
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			n.staged.Range(func(k, v any) bool {
				o := v.(ipc.Owner)
				if time.Until(time.Unix(0, o.Until)) < 30*time.Second {
					o.Until = time.Now().Add(time.Minute).UnixNano()
					if n.ownership(ctx, o, true) == nil && !n.staged.CompareAndSwap(k, v, o) {
						if o.Kind == "MESSAGE" {
							n.ownership(ctx, o, false)
						}
					}
				}
				return true
			})
			n.pending.Range(func(k, v any) bool {
				id := k.(string)
				o := v.(ipc.Owner)
				records := n.ledger.Tasks("", id)
				if len(records) == 0 || records[0].Done() {
					if len(records) > 0 {
						r := records[0]
						log.Printf("terminal=%s state=%s reason=%s decision=%v", id, r.State, r.Reason, r.Decision)
					}
					n.ownership(ctx, o, false)
					n.pending.Delete(id)
				} else if time.Until(time.Unix(0, o.Until)) < 30*time.Second {
					o.Until = time.Now().Add(time.Minute).UnixNano()
					if n.ownership(ctx, o, true) == nil {
						n.pending.Store(k, o)
					}
				}
				return true
			})
		}
	}
}
