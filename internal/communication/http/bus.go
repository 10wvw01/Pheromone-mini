package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"
	"triggerEngine/internal/mock/eventbus"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
)

type Subscription struct {
	ID    string   `json:"subscriber_id"`
	Names []string `json:"event_names"`
}
type Frame struct {
	Type  string   `json:"type"`
	Event *c.Event `json:"event,omitempty"`
}

func BusAPI(m *http.ServeMux, b *eventbus.Bus) {
	m.HandleFunc("POST /v1/events/publish", func(w http.ResponseWriter, r *http.Request) {
		var x c.Event
		if !Decode(w, r, &x) {
			return
		}
		x.T[4] = timing.Stamp()
		if e := b.Publish(x); e != nil {
			Send(w, 429, nil, e)
			return
		}
		Send(w, 200, true, nil)
	})
	m.HandleFunc("POST /v1/subscriptions", func(w http.ResponseWriter, r *http.Request) {
		var s Subscription
		if !Decode(w, r, &s) {
			return
		}
		if s.ID == "" || len(s.Names) == 0 {
			Send(w, 400, nil, errors.New("INVALID_ARGUMENT"))
			return
		}
		ch, done := b.Subscribe(s.ID, s.Names)
		defer done()
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w)
		f := Frame{Type: "subscription_ready"}
		for {
			if enc.Encode(f) != nil || http.NewResponseController(w).Flush() != nil {
				return
			}
			select {
			case <-r.Context().Done():
				return
			case e := <-ch:
				f = Frame{"event", &e}
			}
		}
	})
}

type Bus struct {
	URL    string
	Ctx    context.Context
	Events chan c.Event
}

func (b Bus) Publish(ctx context.Context, e c.Event) error {
	return Post(ctx, b.URL+"/v1/events/publish", e, nil)
}

type stream struct {
	*json.Decoder
	io.Closer
}

func (b Bus) open(s Subscription) (stream, error) {
	data, _ := json.Marshal(s)
	r, e := http.NewRequestWithContext(b.Ctx, "POST", b.URL+"/v1/subscriptions", bytes.NewReader(data))
	if e != nil {
		return stream{}, e
	}
	res, e := (&http.Client{Transport: streamTransport}).Do(r)
	if e != nil {
		return stream{}, e
	}
	d := json.NewDecoder(res.Body)
	var f Frame
	if res.StatusCode != 200 || d.Decode(&f) != nil || f.Type != "subscription_ready" {
		res.Body.Close()
		return stream{}, errors.New("SUBSCRIPTION_ERROR")
	}
	return stream{d, res.Body}, nil
}

var streamTransport = &http.Transport{ResponseHeaderTimeout: 3 * time.Second}

func (b Bus) Subscribe(ctx context.Context, id string, n []string, install func()) error {
	s := Subscription{id, n}
	d, e := b.open(s)
	if e != nil {
		return e
	}
	install()
	go func() {
		for {
			var f Frame
			if d.Decode(&f) != nil {
				d.Close()
				for {
					select {
					case <-b.Ctx.Done():
						return
					case <-time.After(time.Second):
					}
					d, e = b.open(s)
					if e == nil {
						break
					}
					log.Print(e)
				}
				continue
			}
			if f.Event != nil {
				f.Event.T[5] = timing.Stamp()
				select {
				case b.Events <- *f.Event:
				case <-b.Ctx.Done():
					d.Close()
					return
				}
			}
		}
	}()
	return nil
}
