package transport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
	"triggerEngine/internal/node/noderesource"
	"triggerEngine/internal/node/scheduler"
	"triggerEngine/internal/node/scheduler/scoring"
	"triggerEngine/internal/platform/timing"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/runtime/manager"
	"triggerEngine/internal/runtime/taskqueue"
	c "triggerEngine/pkg/contract"
)

type sample struct{}

func (sample) Sample() (c.Snapshot, error) {
	return c.Snapshot{Limit: c.Budget{CPU: 1000, Memory: 512 << 20}, At: timing.Now()}, nil
}

type nodeTest struct {
	n       Node
	first   chan struct{}
	reports atomic.Int32
}

func (a *nodeTest) Register(ctx context.Context, id string) (c.RuntimeIdentity, error) {
	return a.n.Register(ctx, id)
}
func (a *nodeTest) Report(ctx context.Context, s c.Snapshot) error {
	// Withhold the independent state feed after registration to isolate Resolve.
	if a.reports.Add(1) > 1 {
		return nil
	}
	e := a.n.Report(ctx, s)
	close(a.first)
	return e
}
func TestLostHTTPAck(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	l := noderesource.New(resource.Standard())
	d := new(Dispatcher)
	m := http.NewServeMux()
	d.API(m, l)
	node := httptest.NewServer(m)
	defer node.Close()
	var sends atomic.Int32
	api := http.NewServeMux()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/v1/tasks/dispatch" {
			sends.Add(1)
			discard := httptest.NewRecorder()
			api.ServeHTTP(discard, r)
			http.Error(w, "lost ack", http.StatusGatewayTimeout)
			return
		}
		api.ServeHTTP(w, r)
	}))
	defer server.Close()
	client := &nodeTest{n: Node{URL: node.URL, Endpoint: server.URL}, first: make(chan struct{})}
	q := make(taskqueue.Queue, 1)
	rt := &manager.Runtime{Q: q, Workers: 1, Capacity: 1, Client: client, Policy: resource.Standard(), Probe: sample{}}
	RuntimeAPI(api, rt, make(chan c.Message, 1))
	go rt.Run(ctx)
	select {
	case <-client.first:
	case <-time.After(2 * time.Second):
		t.Fatal("register")
	}
	s := scheduler.Scheduler{L: l, S: scoring.Default{}, D: d}
	x := c.TaskInstance{Artifact: c.Artifact{Platform: c.Local()}}
	x.TaskID = c.ID()
	x.Definition.Resource = c.Demand{Cores: .2, MB: 32}
	s.Schedule(ctx, x)
	if l.Tasks("", x.TaskID)[0].State != "DISPATCH_UNKNOWN" || len(q) != 1 || l.Views()[0].Pending.Queue != 1 {
		t.Fatal("release before resolution")
	}
	go s.Reconcile(ctx)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	limit := time.After(time.Second)
	for l.Tasks("", x.TaskID)[0].State != "QUEUED" {
		select {
		case <-ticker.C:
		case <-limit:
			t.Fatal("not resolved")
		}
	}
	if sends.Load() != 1 || len(q) != 1 {
		t.Fatal("duplicate delivery")
	}
}
