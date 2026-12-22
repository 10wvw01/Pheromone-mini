package eventbus

import (
	"errors"
	"sync"
	c "triggerEngine/pkg/contract"
)

type Bus struct {
	mu       sync.Mutex
	subs     map[string]chan c.Event
	Capacity int
}

func (b *Bus) Subscribe(id string) (<-chan c.Event, func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.subs == nil {
		b.subs = map[string]chan c.Event{}
	}
	ch := make(chan c.Event, b.Capacity)
	b.subs[id] = ch
	return ch, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.subs[id] == ch {
			delete(b.subs, id)
		}
	}
}
func (b *Bus) Publish(e c.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.subs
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
