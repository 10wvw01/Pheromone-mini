package runtime

import (
	"bytes"
	"encoding/gob"
	"sync"
	"time"
	"triggerEngine/internal/communication/ipc"
	api "triggerEngine/pkg/taskapi"
)

type receipt struct {
	done  chan struct{}
	ack   ipc.MessageAck
	until time.Time
}
type Adapter struct {
	mu       sync.Mutex
	seen     map[string]*receipt
	TTL      time.Duration
	finished []string
	After    func(api.Message, time.Time)
	Handler  func(string) api.Actor
}

func (a *Adapter) Deliver(m ipc.MessageWire, pid string) ipc.MessageAck {
	ack := ipc.MessageAck{ID: m.MessageID}
	if m.Pid == nil || m.Pid.ProcessID != pid || pid == "" || m.MessageID == "" {
		ack.Reason = "PROCESS_OFFLINE"
		return ack
	}
	a.mu.Lock()
	if a.seen == nil {
		a.seen = map[string]*receipt{}
	}
	now := time.Now()
	for len(a.finished) > 0 {
		id := a.finished[0]
		if now.Before(a.seen[id].until) {
			break
		}
		delete(a.seen, id)
		a.finished = a.finished[1:]
	}
	if r := a.seen[m.MessageID]; r != nil {
		a.mu.Unlock()
		<-r.done
		return r.ack
	}
	if len(a.seen) >= 10000 {
		a.mu.Unlock()
		ack.Reason = "QUEUE_FULL"
		return ack
	}
	r := &receipt{done: make(chan struct{})}
	a.seen[m.MessageID] = r
	a.mu.Unlock()
	ack = a.invoke(m)
	a.mu.Lock()
	r.ack = ack
	r.until = time.Now().Add(a.TTL)
	a.finished = append(a.finished, m.MessageID)
	close(r.done)
	a.mu.Unlock()
	return ack
}
func (a *Adapter) invoke(m ipc.MessageWire) (ack ipc.MessageAck) {
	ack.ID = m.MessageID
	defer func() {
		if recover() != nil {
			ack.Reason = "ACTOR_PANIC"
		}
	}()
	msg := api.Message{Pid: m.Pid, Objs: []*api.ObjRef{}}
	if gob.NewDecoder(bytes.NewReader(m.MsgGob)).Decode(&msg.Msg) != nil || msg.Msg == nil {
		ack.Reason = "GOB_DECODE_ERROR"
		return
	}
	for i := range m.Objs {
		msg.Objs = append(msg.Objs, &m.Objs[i])
	}
	a.Handler(m.Pid.ProcessID).OnMessage(msg)
	if a.After != nil {
		a.After(msg, time.Now())
	}
	ack.OK = true
	return
}
