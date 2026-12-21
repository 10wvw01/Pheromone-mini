package eventbus

import (
	"testing"
	c "triggerEngine/pkg/contract"
)

func TestBackpressure(t *testing.T) {
	b := Bus{Capacity: 1}
	ch, close1 := b.Subscribe("a", []string{"event"})
	e := c.Event{EventName: "event", Bucket: "b", Key: "k"}
	if b.Publish(e) != nil || b.Publish(e) == nil || <-ch != e {
		t.Fatal("buffer")
	}
	ch2, close2 := b.Subscribe("a", []string{"event"})
	close1()
	if b.Publish(e) != nil || <-ch2 != e {
		t.Fatal("resubscribe")
	}
	close2()
	if b.Publish(e) == nil {
		t.Fatal("no subscriber")
	}
}
