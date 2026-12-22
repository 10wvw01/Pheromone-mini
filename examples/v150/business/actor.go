package business

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"
	api "triggerEngine/pkg/taskapi"
)

type completion struct {
	id string
	at time.Time
}
type Actor struct {
	sdk  *api.DataSDK
	done chan completion
}

func NewActor() *Actor                     { return &Actor{done: make(chan completion, 1)} }
func (a Actor) Bind(s *api.DataSDK) *Actor { a.sdk = s; return &a }
func (a *Actor) OnMessage(m api.Message) {
	n, ok := m.Msg.(*ResultNotify)
	if !ok || n.Code != 0 || len(m.Objs) != 1 {
		panic("unexpected message")
	}
	var result ResultDataB
	if a.sdk.Get(m.Objs[0], &result) != nil || result.SessionID != n.SessionID || string(result.Result) != "PHEROMONE" {
		panic("invalid result")
	}
}
func (a *Actor) Completed(m api.Message, at time.Time) {
	select {
	case a.done <- completion{m.Msg.(*ResultNotify).SessionID, at}:
	default:
		panic("unexpected session")
	}
}

// The sample accepts a local benchmark command from kubectl exec.
func (a *Actor) Run(ctx context.Context, sdk func() *api.DataSDK) {
	for ctx.Err() == nil {
		time.Sleep(100 * time.Millisecond)
		s := sdk()
		if s == nil {
			continue
		}
		b, e := os.ReadFile("/tmp/run")
		if e != nil {
			continue
		}
		os.Remove("/tmp/run")
		var round string
		var count int
		if _, e = fmt.Sscan(string(b), &round, &count); e != nil || count < 1 || count > 10000 {
			continue
		}
		log.Printf("start_round=%s", round)
	samples:
		for i := range count {
			id := fmt.Sprintf("%s-%d", round, i)
			start := time.Now()
			ref, e := Submit(s, SessionDataA{id, []byte("pheromone")})
			var n *api.NotifyError
			if e != nil {
				log.Printf("put error=%v", e)
				if !errors.As(e, &n) {
					break
				}
			}
			select {
			case got := <-a.done:
				if got.id != id {
					log.Fatal("wrong session")
				}
				log.Printf("metric=e2e ns=%d session=%s ref=%s", got.at.Sub(start), id, ref.ID)
			case <-time.After(5 * time.Second):
				log.Printf("timeout session=%s", id)
				break samples
			case <-ctx.Done():
				return
			}
		}
		log.Printf("end_round=%s", round)
	}
}

// Submit retries only an explicit refusal before allocation. Never replay a
// committed or ambiguous write, even if the notification timed out.
func Submit(s *api.DataSDK, obj any) (api.ObjRef, error) {
	for attempt := 0; ; attempt++ {
		ref, e := s.Put(obj)
		if e == nil || ref.ID != "" || e.Error() != "EVENT_BACKPRESSURE" || attempt == 5 {
			return ref, e
		}
		log.Printf("backpressure attempt=%d", attempt+1)
		time.Sleep(time.Millisecond << attempt)
	}
}
