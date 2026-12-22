package datapool

import (
	"context"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"
	"triggerEngine/internal/app"
	"triggerEngine/internal/platform/config"
	"triggerEngine/mock/ipc"
	a "triggerEngine/pkg/taskapi"
)

type Server struct {
	Arena                                      *Arena
	App                                        *app.App
	Settings                                   config.Service
	pending                                    chan struct{}
	readingACK                                 bool
	sub                                        sync.Mutex
	link                                       *ipc.Link
	acks                                       chan ipc.Frame
	puts, gets, failed, pressure, full, notify atomic.Uint64
}

func (s *Server) Run(ctx context.Context) error {
	log.Printf("pool_epoch=%s config_sha256=%s", s.Arena.epoch, s.App.SHA)
	go func() {
		t := time.NewTicker(s.Settings.Reap)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				u, n, o, l, r, x := s.Arena.Reap(now)
				stats := s.Stats()
				log.Printf("used=%d free=%d largest=%d objects=%d owners=%d reclaimed=%d expired_owners=%d pending=%t puts=%d gets=%d errors=%d pressure=%d full=%d notify_errors=%d", u, s.Settings.Capacity-HeaderSize-u, l, n, o, r, x, s.busy(), stats.Puts, stats.Gets, stats.Errors, stats.Backpressure, stats.Full, stats.NotifyErrors)
			}
		}
	}()
	return ipc.Serve(ctx, s.Settings, s.Settings.Pool, s.handle)
}
func (s *Server) handle(l ipc.Link, f ipc.Frame) (v any, e error) {
	defer func() {
		if e != nil && e != ipc.Handled {
			s.failed.Add(1)
		}
	}()
	if f.AppName != s.App.Name && !(f.Type == "DP_HELLO" && f.AppName == "") {
		return nil, errors.New("APP_SCOPE_MISMATCH")
	}
	invalid := errors.New("INVALID_ARGUMENT")
	switch f.Type {
	case "DP_HELLO", "DP_HEARTBEAT", "SUBSCRIBE_EVENTS":
		var h ipc.Hello
		if f.Decode(&h) != nil {
			return nil, invalid
		}
		if (h.SHA != "" || f.Type == "SUBSCRIBE_EVENTS") && h.SHA != s.App.SHA {
			return nil, errors.New("APP_CONFIG_MISMATCH")
		}
		out := ipc.Hello{SHA: s.App.SHA, Epoch: s.Arena.epoch, App: s.App.Name, Ready: true}
		if f.Type != "SUBSCRIBE_EVENTS" {
			return out, nil
		}
		return nil, s.subscribe(l, f.Reply(out, nil))
	case "PUT_OBJECT":
		var req ipc.PutObjectRequest
		if f.Decode(&req) != nil || req.AppName != f.AppName || req.RequestID != f.RequestID || req.SourcePID == nil || req.SourcePID.ProcessID == "" || len(req.Data) == 0 || len(req.Data) > s.Settings.Object {
			return nil, invalid
		}
		return s.put(req)
	case "GET_OBJECT":
		var req ipc.GetObjectRequest
		if f.Decode(&req) != nil || req.AppName != f.AppName || req.RequestID != f.RequestID {
			return nil, invalid
		}
		b, e := s.Arena.Read(req.ObjRef)
		if e != nil {
			return nil, e
		}
		s.gets.Add(1)
		return ipc.GetObjectResponse{RequestID: f.RequestID, ObjectType: req.ObjRef.Type, Data: b}, nil
	case "OBJECT_RETAIN", "OBJECT_RELEASE":
		var o ipc.Owner
		if f.Decode(&o) != nil || o.ID == "" || (o.Kind != "TASK" && o.Kind != "MESSAGE") {
			return nil, invalid
		}
		return nil, s.Arena.Owner(o, f.Type == "OBJECT_RETAIN")
	}
	return nil, errors.New("UNKNOWN_MESSAGE_TYPE")
}
func (s *Server) subscribe(l ipc.Link, reply ipc.Frame) error {
	s.sub.Lock()
	if s.link != nil {
		s.link.Close()
	}
	ch := make(chan ipc.Frame, 1)
	s.link = &l
	s.acks = ch
	e := l.WriteFrame(reply)
	l.SetDeadline(time.Time{})
	s.sub.Unlock()
	defer func() {
		close(ch)
		s.sub.Lock()
		if s.link == &l {
			s.link = nil
		}
		s.sub.Unlock()
	}()
	for e == nil && ackReadable(&l, true) {
		// Publish the handoff before consuming bytes. A competing reservation
		// either sees them on the socket or observes readingACK under sub.
		s.sub.Lock()
		if s.link != &l || s.pending == nil || s.readingACK {
			s.sub.Unlock()
			break
		}
		s.readingACK = true
		s.sub.Unlock()
		var ack ipc.Frame
		ack, e = l.ReadFrame()
		if e != nil {
			break
		}
		select {
		case ch <- ack:
		default:
			return ipc.Handled
		}
	}
	return ipc.Handled
}
func (s *Server) deliver(event ipc.EventDTO) bool {
	s.sub.Lock()
	l, ch := s.link, s.acks
	s.sub.Unlock()
	if l == nil {
		return false
	}
	deadline := time.Now().Add(s.Settings.Event)
	l.SetWriteDeadline(deadline)
	if l.WriteFrame(ipc.New("EVENT_NOTIFY", "", event.AppName, event)) == nil {
		select {
		case ack := <-ch:
			var x ipc.EventAckDTO
			if ack.Type == "EVENT_ACK" && ack.AppName == event.AppName && ack.Error == nil && ack.Decode(&x) == nil && x.ObjRef == event.Objs[0] {
				return true
			}
		case <-time.After(time.Until(deadline)):
		}
	}
	l.Close()
	return false
}
func (s *Server) busy() bool {
	s.sub.Lock()
	defer s.sub.Unlock()
	return s.pending != nil
}

// A complete ACK may be waiting in the kernel or being validated. In either
// case finish that slot first. Never wait for more bytes or queue a Put.
func (s *Server) reserve() bool {
	s.sub.Lock()
	defer s.sub.Unlock()
	if done := s.pending; done != nil {
		if !s.readingACK && (s.link == nil || !ackReadable(s.link, false)) {
			return false
		}
		s.sub.Unlock()
		<-done
		s.sub.Lock()
		if s.pending != nil {
			return false
		}
	}
	s.pending = make(chan struct{})
	return true
}

func (s *Server) release() {
	s.sub.Lock()
	close(s.pending)
	s.pending = nil
	s.readingACK = false
	s.sub.Unlock()
}

func (s *Server) put(req ipc.PutObjectRequest) (ipc.PutObjectResponse, error) {
	out := ipc.PutObjectResponse{RequestID: req.RequestID}
	var rule app.Trigger
	for _, o := range s.App.Objects {
		if o.Type == req.ObjectType {
			rule = o.Event
			break
		}
	}
	if rule.Type == "" {
		return out, errors.New("OBJECT_TYPE_NOT_REGISTERED")
	}
	if !s.reserve() {
		s.pressure.Add(1)
		return out, errors.New("EVENT_BACKPRESSURE")
	}
	start := time.Now()
	ref, e := s.Arena.Store(req.ObjectType, req.Data)
	if e != nil {
		s.full.Add(1)
		s.release()
		return out, e
	}
	store := time.Since(start)
	start = time.Now()
	ev := ipc.EventDTO{AppName: req.AppName, Category: rule.Category, Type: rule.Type, Objs: []a.ObjRef{ref}, Pid: req.SourcePID, PoolEpoch: s.Arena.epoch}
	build := time.Since(start)
	start = time.Now()
	out.ObjRef = ref
	out.Committed = true
	out.Notified = s.deliver(ev)
	elapsed := time.Since(start)
	s.Arena.Owner(ipc.Owner{Kind: "EVENT", ID: ref.ID, Ref: ref}, false)
	s.release()
	s.puts.Add(1)
	log.Printf("metric=store ns=%d ref=%s\nmetric=build ns=%d ref=%s\nmetric=notify ns=%d ref=%s ack=%t", store, ref.ID, build, ref.ID, elapsed, ref.ID, out.Notified)
	if !out.Notified {
		s.notify.Add(1)
		return out, errors.New("NOTIFY_ERROR")
	}
	return out, nil
}

type Stats struct{ Puts, Gets, Errors, Backpressure, Full, NotifyErrors uint64 }

func (s *Server) Stats() Stats {
	return Stats{s.puts.Load(), s.gets.Load(), s.failed.Load(), s.pressure.Load(), s.full.Load(), s.notify.Load()}
}
