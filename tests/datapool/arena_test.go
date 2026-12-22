package datapool_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"triggerEngine/mock/datapool"
	"triggerEngine/mock/datasdk"

	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
	"triggerEngine/internal/app"
	"triggerEngine/internal/platform/config"
	"triggerEngine/mock/ipc"
	a "triggerEngine/pkg/taskapi"
)

func arena(t *testing.T, n int) *datapool.Arena {
	r, e := datapool.Open(n+datapool.HeaderSize, time.Minute)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { r.Close() })
	return r
}
func TestAllocatorOwners(t *testing.T) {
	r := arena(t, 32)
	if h := r.Header(); h.Magic != "PM150SHM" || h.Capacity != 96 || h.Version != 1 || h.Epoch == "" {
		t.Fatal("HeaderSize")
	}
	refs := []a.ObjRef{}
	for range 4 {
		ref, e := r.Store("T", []byte("abcdef"))
		if e != nil {
			t.Fatal(e)
		}
		refs = append(refs, ref)
		r.Owner(ipc.Owner{Kind: "EVENT", ID: ref.ID, Ref: ref}, false)
	}
	if _, e := r.Store("T", []byte("x")); e == nil || e.Error() != "POOL_FULL" {
		t.Fatal(e)
	}
	o := ipc.Owner{Kind: "TASK", ID: "t", Ref: refs[0], Until: time.Now().Add(time.Hour).UnixNano()}
	for range 2 {
		if e := r.Owner(o, true); e != nil {
			t.Fatal(e)
		}
	}
	u, n, k, l, _, _ := r.Reap(time.Now().Add(2 * time.Minute))
	if u != 8 || n != 1 || k != 1 || l != 24 {
		t.Fatal(u, n, k, l)
	}
	if _, e := arena(t, 32).Read(refs[0]); e == nil || e.Error() != "OBJECT_EXPIRED" {
		t.Fatal(e)
	}
	for range 2 {
		if e := r.Owner(o, false); e != nil {
			t.Fatal(e)
		}
	}
	u, n, k, l, _, _ = r.Reap(time.Now().Add(2 * time.Minute))
	if u != 0 || n != 0 || k != 0 || l != 32 {
		t.Fatal(u, n, k, l)
	}
	for range 1000 {
		ref, e := r.Store("T", make([]byte, 32))
		if e != nil {
			t.Fatal(e)
		}
		r.Owner(ipc.Owner{Ref: ref, ID: ref.ID, Kind: "EVENT"}, false)
		r.Reap(time.Now().Add(time.Hour))
	}
}
func TestConcurrentLifecycle(t *testing.T) {
	r := arena(t, 1024)
	b := []byte("immutable")
	ref, _ := r.Store("T", b)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o := ipc.Owner{Kind: "TASK", ID: "id", Ref: ref, Until: time.Now().Add(time.Hour).UnixNano()}
			for range 500 {
				r.Owner(o, true)
				v, e := r.Read(ref)
				if e != nil || !bytes.Equal(v, b) {
					t.Error(e)
					return
				}
				v[0] = 0
				r.Owner(o, false)
				r.Reap(time.Now())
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
	dp := datapool.Server{Arena: r, App: &app.App{Name: "app", SHA: "sha", Objects: []app.Object{{Type: "Sample", Event: app.Trigger{Category: "task", Type: "ready"}}}}, Settings: s}
	ctx := t.Context()
	sdk := datasdk.New(ctx, s, "app", "pid")
	if _, e := sdk.Put(Sample{}); e == nil {
		t.Fatal("missing socket")
	}
	if e := dp.Run(ctx); e != nil {
		t.Fatal(e)
	}
	for _, obj := range []any{nil, (*Sample)(nil), struct{}{}, map[string]int{}, 1, Other{}} {
		if ref, e := sdk.Put(obj); e == nil || ref.ID != "" || r.Header().Used != 0 {
			t.Fatal(ref, e)
		}
	}
	var ne *a.NotifyError
	ref, e := sdk.Put(Sample{"offline"})
	if !errors.As(e, &ne) || ne.ObjRef != ref || ref.ID == "" {
		t.Fatal(ref, e)
	}
	var out Sample
	if sdk.Get(&ref, &out) != nil || out.Value != "offline" || sdk.Get(&ref, &Other{}) == nil || sdk.Get(nil, &out) == nil || datasdk.New(ctx, s, "other", "pid").Get(&ref, &out) == nil {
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
		if e = l.Exchange(ipc.Request("SUBSCRIBE_EVENTS", "app", ipc.Hello{SHA: "sha"}), &h); e != nil || h.Epoch != r.Header().Epoch {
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
		_, _, owners, _, _, _ := r.Reap(time.Now())
		if owners != 0 {
			t.Fatal(owners)
		}
		l.Close()
	}
	if dp.Stats().Puts != 4 || dp.Stats().Backpressure != 1 {
		t.Fatal(dp.Stats().Puts)
	}
	t.Run("ACKHandoff", testACKHandoff)
}

func TestConcurrentPutGet(t *testing.T) {
	s := config.Read()
	s.Pool = t.TempDir() + "/dp"
	r := arena(t, 65536)
	dp := datapool.Server{Arena: r, App: &app.App{Name: "app", Objects: []app.Object{{Type: "Sample", Event: app.Trigger{Category: "task", Type: "ready"}}}}, Settings: s}
	ctx := t.Context()
	if e := dp.Run(ctx); e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sdk := datasdk.New(ctx, s, "app", "pid")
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
	u, n, o, _, _, _ := r.Reap(time.Now())
	sum := 0
	for i := range 12 {
		for j := range 10 {
			size := len(fmt.Sprintf(`{"Value":"%d/%d"}`, i, j))
			sum += (size + 7) &^ 7
		}
	}
	if sum != u || o != 0 || n != 120 || uint64(sum) != r.Header().Used {
		t.Fatal(u, n, o, sum)
	}
}

func TestSlidingRetentionAndLease(t *testing.T) {
	r := arena(t, 64)
	ref, e := r.Store("Sample", []byte("{}"))
	if e != nil {
		t.Fatal(e)
	}
	r.Owner(ipc.Owner{Kind: "EVENT", ID: ref.ID, Ref: ref}, false)
	// Reap at the original expiry after a successful Get extends retention.
	expiry := time.Now().Add(time.Minute)
	time.Sleep(time.Millisecond)
	if _, e = r.Read(ref); e != nil {
		t.Fatal(e)
	}
	if _, n, _, _, _, _ := r.Reap(expiry); n != 1 {
		t.Fatal("read did not extend TTL")
	}
	wrong := ref
	wrong.Type = "Other"
	if _, e = r.Read(wrong); e == nil || e.Error() != "OBJECT_TYPE_MISMATCH" {
		t.Fatal(e)
	}
	o := ipc.Owner{Kind: "MESSAGE", ID: "id", Ref: ref, Until: time.Now().Add(2 * time.Minute).UnixNano()}
	if e = r.Owner(o, true); e != nil {
		t.Fatal(e)
	}
	if _, n, _, _, _, _ := r.Reap(time.Now().Add(90 * time.Second)); n != 1 {
		t.Fatal("early expiry")
	}
	if _, n, _, _, _, x := r.Reap(time.Now().Add(3 * time.Minute)); n != 0 || x != 1 {
		t.Fatal(n, x)
	}
	if _, e = r.Read(ref); e == nil {
		t.Fatal("expired object still visible")
	}
}

// Model Node dispatching work immediately after writing EVENT_ACK, without
// waiting for the previous Put response. Use real UDS clients on both paths.
func testACKHandoff(t *testing.T) {
	s := config.Read()
	s.Pool = t.TempDir() + "/dp"
	s.Event = time.Second
	r := arena(t, 65536)
	dp := datapool.Server{Arena: r, App: &app.App{Name: "app", SHA: "sha", Objects: []app.Object{{Type: "Sample", Event: app.Trigger{Category: "task", Type: "ready"}}}}, Settings: s}
	ctx := t.Context()
	if err := dp.Run(ctx); err != nil {
		t.Fatal(err)
	}
	l, err := ipc.Dial(ctx, s, s.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.SetDeadline(time.Now().Add(15 * time.Second))
	if err := l.Exchange(ipc.Request("SUBSCRIBE_EVENTS", "app", ipc.Hello{SHA: "sha"}), &ipc.Hello{}); err != nil {
		t.Fatal(err)
	}
	sdk := datasdk.New(ctx, s, "app", "pid")
	const count = 256
	done := make(chan error, count)
	var wg sync.WaitGroup
	defer wg.Wait()
	for i := range count {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := sdk.Put(Sample{Value: fmt.Sprint(i)})
			done <- err
		}()
		l.SetReadDeadline(time.Now().Add(2 * time.Second))
		f, err := l.ReadFrame()
		var ev ipc.EventDTO
		if err != nil || f.Decode(&ev) != nil || len(ev.Objs) != 1 {
			t.Fatalf("event %d: %v, stats %+v", i, err, dp.Stats())
		}
		ack := ipc.New("EVENT_ACK", "", "app", ipc.EventAckDTO{ObjRef: ev.Objs[0]})
		if i == 0 {
			data, err := json.Marshal(ack)
			if err != nil {
				t.Fatal(err)
			}
			frame := binary.BigEndian.AppendUint32(nil, uint32(len(data)))
			frame = append(frame, data...)
			used := r.Header().Used
			if _, err := l.Write(frame[:len(frame)-1]); err != nil {
				t.Fatal(err)
			}
			if ref, err := sdk.Put(Sample{}); err == nil || err.Error() != "EVENT_BACKPRESSURE" || ref.ID != "" || r.Header().Used != used {
				t.Fatal("partial ACK freed slot", ref, err)
			}
			if _, err := l.Write(frame[len(frame)-1:]); err != nil {
				t.Fatal(err)
			}
		} else if err := l.WriteFrame(ack); err != nil {
			t.Fatal(err)
		}
	}
	for range count {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if st := dp.Stats(); st.Puts != count || st.Backpressure != 1 || st.NotifyErrors != 0 {
		t.Fatal(st)
	}
}
