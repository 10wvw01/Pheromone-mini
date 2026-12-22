package datapool

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
	"triggerEngine/internal/app"
	"triggerEngine/internal/communication/ipc"
	"triggerEngine/internal/platform/config"
	a "triggerEngine/pkg/taskapi"
)

func arena(t *testing.T, n int) *Arena {
	r, e := Open(n+header, time.Minute)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { r.Close() })
	return r
}
func TestAllocatorOwners(t *testing.T) {
	r := arena(t, 32)
	if string(r.data[:8]) != "PM150SHM" || binary.LittleEndian.Uint64(r.data[16:]) != 96 {
		t.Fatal("header")
	}
	refs := []a.ObjRef{}
	for range 4 {
		ref, e := r.store("T", []byte("abcdef"))
		if e != nil {
			t.Fatal(e)
		}
		refs = append(refs, ref)
		r.owner(ipc.Owner{Kind: "EVENT", ID: ref.ID, Ref: ref}, false)
	}
	if _, e := r.store("T", []byte("x")); e == nil || e.Error() != "POOL_FULL" {
		t.Fatal(e)
	}
	o := ipc.Owner{Kind: "TASK", ID: "t", Ref: refs[0], Until: time.Now().Add(time.Hour).UnixNano()}
	for range 2 {
		if e := r.owner(o, true); e != nil {
			t.Fatal(e)
		}
	}
	u, n, k, l, _, _ := r.reap(time.Now().Add(2 * time.Minute))
	if u != 8 || n != 1 || k != 1 || l != 24 {
		t.Fatal(u, n, k, l)
	}
	if _, e := arena(t, 32).read(refs[0]); e == nil || e.Error() != "OBJECT_EXPIRED" {
		t.Fatal(e)
	}
	for range 2 {
		if e := r.owner(o, false); e != nil {
			t.Fatal(e)
		}
	}
	u, n, k, l, _, _ = r.reap(time.Now().Add(2 * time.Minute))
	if u != 0 || n != 0 || k != 0 || l != 32 {
		t.Fatal(u, n, k, l)
	}
	for range 1000 {
		ref, e := r.store("T", make([]byte, 32))
		if e != nil {
			t.Fatal(e)
		}
		r.owner(ipc.Owner{Ref: ref, ID: ref.ID, Kind: "EVENT"}, false)
		r.reap(time.Now().Add(time.Hour))
	}
}
func TestConcurrentLifecycle(t *testing.T) {
	r := arena(t, 1024)
	b := []byte("immutable")
	ref, _ := r.store("T", b)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o := ipc.Owner{Kind: "TASK", ID: "id", Ref: ref, Until: time.Now().Add(time.Hour).UnixNano()}
			for range 500 {
				r.owner(o, true)
				v, e := r.read(ref)
				if e != nil || !bytes.Equal(v, b) {
					t.Error(e)
					return
				}
				v[0] = 0
				r.owner(o, false)
				r.reap(time.Now())
			}
		}()
	}
	wg.Wait()
}

type Sample struct{ Value string }
type Other struct{}

func TestSubscriptionAndSDK(t *testing.T) {
	s := config.Read()
	s.Pool = t.TempDir() + "/dp"
	s.Event = 120 * time.Millisecond
	r := arena(t, 512)
	dp := Server{Arena: r, App: &app.App{Name: "app", SHA: "sha", Objects: []app.Object{{Type: "Sample", Event: app.Trigger{Category: "task", Type: "ready"}}}}, Settings: s}
	ctx := t.Context()
	p := ipc.Pool{Service: s}
	sdk := p.SDK(ctx, "app", "pid")
	if _, e := sdk.Put(Sample{}); e == nil {
		t.Fatal("missing socket")
	}
	if e := dp.Run(ctx); e != nil {
		t.Fatal(e)
	}
	for _, obj := range []any{nil, (*Sample)(nil), struct{}{}, map[string]int{}, 1, Other{}} {
		if ref, e := sdk.Put(obj); e == nil || ref.ID != "" || r.used != 0 {
			t.Fatal(ref, e)
		}
	}
	var ne *a.NotifyError
	ref, e := sdk.Put(Sample{"offline"})
	if !errors.As(e, &ne) || ne.ObjRef != ref || ref.ID == "" {
		t.Fatal(ref, e)
	}
	var out Sample
	if sdk.Get(&ref, &out) != nil || out.Value != "offline" || sdk.Get(&ref, &Other{}) == nil || sdk.Get(nil, &out) == nil || p.SDK(ctx, "other", "pid").Get(&ref, &out) == nil {
		t.Fatal("Get contract")
	}
	sub := func() ipc.Link {
		l, e := ipc.Dial(ctx, s, s.Pool)
		if e != nil {
			t.Fatal(e)
		}
		l.SetDeadline(time.Now().Add(2 * time.Second))
		t.Cleanup(func() { l.Close() })
		var h ipc.Hello
		if e = l.Exchange(ipc.Request("SUBSCRIBE_EVENTS", "app", ipc.Hello{SHA: "sha"}), &h); e != nil || h.Epoch != r.epoch {
			t.Fatal(h, e)
		}
		return l
	}
	if e = ipc.Call(ctx, s, s.Pool, ipc.Request("SUBSCRIBE_EVENTS", "app", ipc.Hello{SHA: "bad"}), nil); e == nil {
		t.Fatal("digest")
	}
	for _, mode := range []string{"timeout", "wrong", "ok"} {
		l := sub()
		done := make(chan error, 1)
		go func() {
			x, e := sdk.Put(&Sample{"online"})
			if x.ID == "" {
				t.Error("missing ref")
			}
			done <- e
		}()
		f, e := l.ReadFrame()
		var ev ipc.EventDTO
		if e != nil || f.Decode(&ev) != nil || ev.Pid.ProcessID != "pid" || ev.Type != "ready" || ev.Objs[0] == ref {
			t.Fatal(ev, e)
		}
		if mode == "timeout" {
			if x, e := sdk.Put(Sample{}); x.ID != "" || e == nil || e.Error() != "EVENT_BACKPRESSURE" {
				t.Fatal(x, e)
			}
		} else {
			x := ev.Objs[0]
			if mode == "wrong" {
				x = ref
			}
			if e = l.WriteFrame(ipc.New("EVENT_ACK", "", "app", ipc.EventAckDTO{ObjRef: x})); e != nil {
				t.Fatal(e)
			}
		}
		e = <-done
		if mode == "ok" && e != nil || mode != "ok" && !errors.As(e, &ne) {
			t.Fatal(mode, e)
		}
		if sdk.Get(&ev.Objs[0], &out) != nil || out.Value != "online" {
			t.Fatal(out)
		}
		_, _, owners, _, _, _ := r.reap(time.Now())
		if owners != 0 {
			t.Fatal(owners)
		}
		l.Close()
	}
	if dp.puts.Load() != 4 || dp.pressure.Load() != 1 {
		t.Fatal(dp.puts.Load())
	}
}

func TestConcurrentPutGet(t *testing.T) {
	s := config.Read()
	s.Pool = t.TempDir() + "/dp"
	r := arena(t, 65536)
	dp := Server{Arena: r, App: &app.App{Name: "app", Objects: []app.Object{{Type: "Sample", Event: app.Trigger{Category: "task", Type: "ready"}}}}, Settings: s}
	ctx := t.Context()
	if e := dp.Run(ctx); e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sdk := (ipc.Pool{Service: s}).SDK(ctx, "app", "pid")
			for j := range 10 {
				v := Sample{Value: fmt.Sprintf("%d/%d", i, j)}
				for attempt := 0; ; attempt++ {
					ref, e := sdk.Put(v)
					if e != nil && e.Error() == "EVENT_BACKPRESSURE" && attempt < 100 {
						time.Sleep(time.Millisecond)
						continue
					}
					var n *a.NotifyError
					if !errors.As(e, &n) {
						t.Error(e)
						return
					}
					var got Sample
					if e = sdk.Get(&ref, &got); e != nil || got != v {
						t.Error(got, v, e)
						return
					}
					break
				}
			}
		}()
	}
	wg.Wait()
	u, n, o, _, _, _ := r.reap(time.Now())
	sum := 0
	for _, v := range r.index {
		sum += v.n
	}
	if sum != u || o != 0 || n != 120 || uint64(sum) != binary.LittleEndian.Uint64(r.data[24:]) {
		t.Fatal(u, n, o, sum)
	}
}

func TestSlidingRetentionAndLease(t *testing.T) {
	r := arena(t, 64)
	ref, e := r.store("Sample", []byte("{}"))
	if e != nil {
		t.Fatal(e)
	}
	r.owner(ipc.Owner{Kind: "EVENT", ID: ref.ID, Ref: ref}, false)
	m := r.index[ref.ID]
	m.until = time.Now().Add(-time.Second)
	if _, e = r.read(ref); e != nil || time.Until(m.until) < time.Second {
		t.Fatal(m, e)
	}
	wrong := ref
	wrong.Type = "Other"
	if _, e = r.read(wrong); e == nil || e.Error() != "OBJECT_TYPE_MISMATCH" {
		t.Fatal(e)
	}
	o := ipc.Owner{Kind: "MESSAGE", ID: "id", Ref: ref, Until: time.Now().Add(2 * time.Minute).UnixNano()}
	if e = r.owner(o, true); e != nil {
		t.Fatal(e)
	}
	if _, n, _, _, _, _ := r.reap(time.Now().Add(90 * time.Second)); n != 1 {
		t.Fatal("early expiry")
	}
	if _, n, _, _, _, x := r.reap(time.Now().Add(3 * time.Minute)); n != 0 || x != 1 {
		t.Fatal(n, x)
	}
	if _, e = r.read(ref); e == nil {
		t.Fatal("expired object still visible")
	}
}
