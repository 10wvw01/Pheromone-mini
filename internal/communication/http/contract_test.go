package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"triggerEngine/internal/node/noderesource"
	"triggerEngine/internal/node/scheduler"
	"triggerEngine/internal/node/scheduler/scoring"
	"triggerEngine/internal/node/taskstate"
	"triggerEngine/internal/platform/config"
	"triggerEngine/internal/platform/timing"
	"triggerEngine/internal/resource"
	c "triggerEngine/pkg/contract"
)

const raw = `{"request_id":"q","scheduler_epoch":"s","target_runtime_id":"r","target_process_id":"p","accept_deadline_ns":500,"task":{"task_id":"a","app_name":"x","so_name":"a.so","func_name":"A","resource":{"cpu_cores":0.2,"memory_mb":32},"event_context":{"event_id":"e","session_id":"session","data_ref":"d","bucket":"b","key":"k"},"target":{"process_id":"p","runtime_id":"r","scheduler_epoch":"s"},"worker_id":2,"deadline":500}}`

func TestRawContract(t *testing.T) {
	var request c.DispatchRequest
	if err := json.Unmarshal([]byte(raw), &request); err != nil || request.Task.Target.ProcessID != "p" || request.Task.WorkerID != 2 || request.Task.EventID != "e" || request.AcceptDeadlineNS != 500 {
		t.Fatal(request, err)
	}
	snap := c.Snapshot{Active: []c.DispatchResult{{Task: request.Task}}}
	for _, x := range []any{request, c.DispatchResponse{}, snap, c.ProcessResourceView{}, taskstate.Record{}, Register{}, c.Event{}, c.Message{}, Frame{}, Subscription{}, request.Task.TaskContext} {
		b, e := json.Marshal(x)
		if e != nil || regexp.MustCompile(`"[^"]*[A-Z][^"]*"\s*:`).Match(b) {
			t.Fatalf("%s %v", b, e)
		}
	}
	b, _ := json.Marshal(request)
	for _, k := range []string{"request_id", "target_runtime_id", "scheduler_epoch", "worker_id", "memory_mb", "accept_deadline_ns", "process_id", "t", "l"} {
		if !bytes.Contains(b, []byte(`"`+k+`"`)) {
			t.Fatal(k)
		}
	}
	b, _ = json.Marshal(Frame{Type: "subscription_ready"})
	if string(b) != `{"type":"subscription_ready"}` {
		t.Fatal(string(b))
	}
	m := http.NewServeMux()
	RuntimeAPI(m, nil, nil)
	for _, body := range []string{strings.Replace(raw, `"request_id":"q",`, "", 1), strings.Replace(raw, "process_id", "ProcessID", -1), strings.Replace(raw, `"key":`, `"extra":1,"key":`, 1)} {
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest("POST", "/internal/v1/tasks/dispatch", strings.NewReader(body)))
		if w.Code != 400 {
			t.Fatal(w.Code)
		}
	}
}
func TestHTTPDeadline(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		t.Run(map[bool]string{true: "accepted", false: "not_received"}[accepted], func(t *testing.T) {
			l := noderesource.New(resource.Standard())
			id := l.Register("r")
			var calls atomic.Int32
			var sent c.TaskInstance
			sent.TaskID = "k"
			sent.Artifact.Platform = c.Local()
			sent.Definition.Resource = c.Demand{Cores: .2, MB: 32}
			received := make(chan c.TaskInstance, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/dispatch") {
					calls.Add(1)
					var body map[string]json.RawMessage
					if json.NewDecoder(r.Body).Decode(&body) != nil || body["request_id"] == nil || body["accept_deadline_ns"] == nil || body["target_process_id"] == nil {
						t.Error("wire")
						return
					}
					var x c.TaskInstance
					if json.Unmarshal(body["task"], &x) != nil || x.Deadline-x.T[11] < 450e6 {
						t.Error("deadline")
					}
					received <- x
					<-time.After(150 * time.Millisecond)
					Send(w, 200, true, nil)
					return
				}
				x := <-received
				state := "REJECTED"
				if accepted {
					state = "QUEUED"
				}
				Send(w, 200, c.DispatchResult{Task: x, Rev: 1, Accepted: accepted, State: state}, nil)
			}))
			defer server.Close()
			d := new(Dispatcher)
			d.addresses.Store(id, server.URL)
			s := scheduler.Scheduler{L: l, S: scoring.Default{}, D: d}
			if e := l.Report(c.Snapshot{RuntimeIdentity: id, At: timing.Now(), Sequence: 1, Platform: c.Local(), Limit: c.Budget{CPU: 1000, Memory: 512 << 20, Queue: 32}}); e != nil {
				t.Fatal(e)
			}
			start := time.Now()
			s.Schedule(t.Context(), sent)
			elapsed := time.Since(start)
			t.Log("dispatch duration", elapsed)
			if elapsed < 90*time.Millisecond || elapsed >= 150*time.Millisecond || len(l.Sweep()) != 1 || l.Views()[0].Pending.Queue != 1 {
				t.Fatal(elapsed, l.Views())
			}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			go s.Reconcile(ctx)
			deadline := time.After(time.Second)
			for len(l.Sweep()) > 0 {
				select {
				case <-deadline:
					t.Fatal("unknown")
				case <-time.After(time.Millisecond):
				}
			}
			if calls.Load() != 1 || l.Tasks("", "k")[0].Accepted != accepted || (!accepted && l.Views()[0].Pending.Queue != 0) {
				t.Fatal("settlement")
			}
		})
	}
}

func TestHTTPFailureSlot(t *testing.T) {
	l := noderesource.New(resource.Standard())
	id := l.Register("r")
	var sends atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sends.Add(1)
		http.Error(w, "bad gateway", 502)
	}))
	defer server.Close()
	d := new(Dispatcher)
	d.addresses.Store(id, server.URL)
	s := scheduler.Scheduler{L: l, S: scoring.Default{}, D: d, Limits: config.Defaults()}
	s.Limits.MaxInflightDispatch = 1
	if err := l.Report(c.Snapshot{RuntimeIdentity: id, At: timing.Now(), Sequence: 1, Platform: c.Local(), Limit: c.Budget{CPU: 1000, Memory: 512 << 20, Queue: 32}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for range 2 {
		var x c.TaskInstance
		x.TaskID = c.ID()
		x.Artifact.Platform = c.Local()
		x.Definition.Resource = c.Demand{Cores: .2, MB: 32}
		s.Schedule(ctx, x)
	}
	if sends.Load() != 2 || len(l.Sweep()) != 2 || l.Views()[0].Pending.CPU != 400 {
		t.Fatal(l.Views())
	}
}
