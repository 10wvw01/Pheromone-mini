package datapool

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"
	h "triggerEngine/internal/communication/http"
	p "triggerEngine/internal/mock/datapool"
	c "triggerEngine/pkg/contract"
)

type Client string

func (u Client) Write(ctx context.Context, m c.Message) (string, error) {
	var x p.Result
	e := h.Post(ctx, string(u)+"/v1/data", m, &x)
	return x.Ref, e
}
func (u Client) Get(ctx context.Context, id string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	r, e := http.NewRequestWithContext(ctx, "GET", string(u)+"/v1/data/"+id, nil)
	if e != nil {
		return nil, e
	}
	res, e := http.DefaultClient.Do(r)
	if e != nil {
		return nil, e
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, errors.New("DATA_READ_ERROR")
	}
	return io.ReadAll(io.LimitReader(res.Body, 16<<20))
}
func API(m *http.ServeMux, pool *p.Pool) {
	m.HandleFunc("GET /internal/v1/counts", func(w http.ResponseWriter, r *http.Request) {
		h.Send(w, 200, map[string]uint64{"committed": pool.Committed.Load(), "published": pool.Published.Load()}, nil)
	})
	m.HandleFunc("GET /internal/v1/sessions/{id}", func(w http.ResponseWriter, r *http.Request) { h.Send(w, 200, pool.Refs(r.PathValue("id")), nil) })
	m.HandleFunc("POST /v1/data", func(w http.ResponseWriter, r *http.Request) {
		var x c.Message
		if !h.Decode(w, r, &x) {
			return
		}
		if x.SessionID == "" || x.Key == "" || x.Bucket == "" || x.Payload == nil {
			h.Send(w, 400, nil, errors.New("DATA_WRITE_ERROR"))
			return
		}
		v, e := pool.Put(r.Context(), x)
		if e != nil {
			h.Send(w, 503, v, errors.New("EVENT_PUBLISH_ERROR"))
			return
		}
		h.Send(w, 200, v, nil)
	})
	m.HandleFunc("GET /v1/data/{id}", func(w http.ResponseWriter, r *http.Request) {
		v, ok := pool.Get(r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Write(v)
	})
	m.HandleFunc("DELETE /internal/v1/sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		pool.Delete(r.PathValue("id"))
		h.Send(w, 200, true, nil)
	})
}
