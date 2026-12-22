package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

type Envelope struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data"`
}

func Send(w http.ResponseWriter, status int, x any, e error) {
	w.Header().Set("Content-Type", "application/json")
	v := Envelope{Code: "OK", Data: x}
	if e != nil {
		v.Code = e.Error()
		v.Message = e.Error()
	}
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
func Decode(w http.ResponseWriter, r *http.Request, x any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<20))
	d.DisallowUnknownFields()
	if d.Decode(x) != nil || d.Decode(new(any)) != io.EOF {
		Send(w, 400, nil, errors.New("INVALID_ARGUMENT"))
		return false
	}
	return true
}
func Post(ctx context.Context, url string, x, y any) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return post(ctx, url, x, y)
}
func post(ctx context.Context, url string, x, y any) error {
	b, e := json.Marshal(x)
	if e != nil {
		return e
	}

	req, e := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(b))
	if e != nil {
		return e
	}
	req.Header.Set("Content-Type", "application/json")
	res, e := http.DefaultClient.Do(req)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	v := Envelope{Data: y}
	if e = json.NewDecoder(res.Body).Decode(&v); e != nil {
		return e
	}
	if res.StatusCode != 200 || v.Code != "OK" {
		return fmt.Errorf("%d %s", res.StatusCode, v.Code)
	}
	return nil
}
func Env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func Serve(port string, m *http.ServeMux, ready func() bool, start func(context.Context)) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { Send(w, 200, true, nil) })
	m.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if ready != nil && !ready() {
			Send(w, 503, false, errors.New("NOT_READY"))
			return
		}
		Send(w, 200, true, nil)
	})
	srv := http.Server{Addr: Env("LISTEN", "127.0.0.1:"+port), Handler: m, ReadHeaderTimeout: 5 * time.Second}
	var done chan struct{}
	if start != nil {
		done = make(chan struct{})
		go func() { defer close(done); start(ctx) }()
	}
	go func() { <-ctx.Done(); srv.Close() }()
	if e := srv.ListenAndServe(); e != http.ErrServerClosed {
		log.Fatal(e)
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(9 * time.Second):
			log.Print("shutdown timeout")
		}
	}
}
