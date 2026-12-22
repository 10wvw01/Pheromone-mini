package datapool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
)

type Publisher interface {
	Publish(context.Context, c.Event) error
}
type Pool struct {
	mu                   sync.RWMutex
	data                 map[string]c.Message
	Committed, Published atomic.Uint64
	Bus                  Publisher
}
type Result struct {
	Ref       string `json:"data_ref"`
	Committed bool   `json:"committed"`
	Status    string `json:"event_publish_status"`
}

func (p *Pool) Put(ctx context.Context, m c.Message) (Result, error) {
	if m.SessionID == "" || m.Bucket == "" || m.Key == "" || m.Payload == nil {
		return Result{}, errors.New("DATA_WRITE_ERROR")
	}
	id := c.ID()
	p.mu.Lock()
	if p.data == nil {
		p.data = map[string]c.Message{}
	}
	p.data[id] = m
	p.mu.Unlock()
	now := timing.Stamp()
	p.Committed.Add(1)
	r := Result{id, true, "FAILED"}

	e := c.Event{EventID: c.ID(), SessionID: m.SessionID, DataRef: id, Bucket: m.Bucket, Key: m.Key}
	e.T[1] = m.Start
	e.T[2] = now
	e.T[3] = timing.Stamp()
	if err := p.Bus.Publish(ctx, e); err != nil {
		r.Status = "FAILED"
		return r, err
	}
	r.Status = "PUBLISHED"
	p.Published.Add(1)
	return r, nil
}
func (p *Pool) Get(id string) ([]byte, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	m, ok := p.data[id]
	return m.Payload, ok
}
func (p *Pool) Delete(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for k, m := range p.data {
		if m.SessionID == id {
			delete(p.data, k)
		}
	}
}

// Refs exposes committed objects for test verification within an isolated session.
func (p *Pool) Refs(session string) map[string]string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := map[string]string{}
	for id, m := range p.data {
		if m.SessionID == session {
			out[m.Key] = id
		}
	}
	return out
}
