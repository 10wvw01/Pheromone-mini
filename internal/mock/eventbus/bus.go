package eventbus

import (
	"errors"
	"sync"
	c "triggerEngine/pkg/contract"
)

type Bus struct {
	mu       sync.Mutex
	subs     map[string]map[string]chan c.Event
	Capacity int
}

func (b *Bus) Subscribe(id string, names []string) (<-chan c.Event, func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.subs == nil {
		b.subs = map[string]map[string]chan c.Event{}
	}
	ch := make(chan c.Event, b.Capacity)
	for _, n := range names {
		if b.subs[n] == nil {
			b.subs[n] = map[string]chan c.Event{}
		}
		b.subs[n][id] = ch
	}
	return ch, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		for _, n := range names {
			if b.subs[n][id] == ch {
				delete(b.subs[n], id)
			}
		}
	}
}
func (b *Bus) Publish(e c.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.subs[e.EventName]
	if len(s) == 0 {
		return errors.New("no subscriber")
	}
	for _, ch := range s {
		if len(ch) == cap(ch) {
			return errors.New("backpressure")
		}
	}
	for _, ch := range s {
		ch <- e
	}
	return nil
}
