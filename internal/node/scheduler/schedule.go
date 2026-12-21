package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"sync/atomic"
	"time"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
)

type TaskDispatcher interface {
	Dispatch(context.Context, c.RuntimeIdentity, c.TaskInstance) (c.DispatchResult, error)
	Resolve(context.Context, c.RuntimeIdentity, string) (c.DispatchResult, error)
}
type ScoringPolicy interface {
	Score(c.TaskInstance, []c.ProcessResourceView) ([]c.ScoredCandidate, error)
}
type Ledger interface {
	Sweep() []c.TaskInstance
	Views() []c.ProcessResourceView
	Reserve(*c.TaskInstance, c.RuntimeIdentity) bool
	Start(c.TaskInstance) bool
	Mark(string, string, string, []string)
	Update(c.DispatchResult)
}
type Scheduler struct {
	L     Ledger
	D     TaskDispatcher
	S     ScoringPolicy
	round atomic.Uint64
}

func (s *Scheduler) Schedule(ctx context.Context, t c.TaskInstance) {
	if !s.L.Start(t) {
		return
	}
	id := t.TaskID
	s.L.Mark(id, "SCHEDULING", "", nil)
	views := s.L.Views()
	t.T[8] = timing.Stamp()
	var candidates []c.ProcessResourceView
	var log []string
	allowed := map[c.RuntimeIdentity]bool{}
	for _, v := range views {
		why := v.State
		n := t.Definition.Resource.Need()
		if why == "READY" {
			switch {
			case v.Platform != t.Artifact.Platform:
				why = "ABI"
			case v.Available.CPU < n.CPU:
				why = "CPU"
			case v.Available.Memory < n.Memory:
				why = "MEMORY"
			case v.Available.Queue < 1:
				why = "QUEUE"
			default:
				candidates = append(candidates, v)
				allowed[v.RuntimeIdentity] = true
			}
		}
		log = append(log, fmt.Sprint(v.ProcessID, " ", why, " ", v.Available))
	}
	t.T[9] = timing.Stamp()
	scores, e := s.S.Score(t, append([]c.ProcessResourceView(nil), candidates...))
	t.T[10] = timing.Stamp()
	bad := e != nil || len(scores) != len(candidates)
	for _, v := range scores {
		if !allowed[v.RuntimeIdentity] || math.IsNaN(v.Score) || math.IsInf(v.Score, 0) {
			bad = true
		}
		delete(allowed, v.RuntimeIdentity)
		log = append(log, fmt.Sprint(v.ProcessID, " score ", v.Score))
	}
	if bad {
		s.L.Mark(id, "FAILED", "INVALID_SCORE", log)
		return
	}
	sort.Slice(scores, func(i, j int) bool {
		if scores[i].Score == scores[j].Score {
			return scores[i].ProcessID < scores[j].ProcessID
		}
		return scores[i].Score > scores[j].Score
	})
	k := 0
	for k < len(scores) && scores[k].Score == scores[0].Score {
		k++
	}
	if k > 1 {
		a := int((s.round.Add(1) - 1) % uint64(k))
		scores = append(append(append([]c.ScoredCandidate{}, scores[a:k]...), scores[:a]...), scores[k:]...)
	}
	s.L.Mark(id, "SCHEDULING", "", log)
	for _, v := range scores {
		if !s.L.Reserve(&t, v.RuntimeIdentity) {
			continue
		}
		slog.Debug("dispatch", "task", id, "process", t.Target.ProcessID, "score", v.Score)
		x, err := s.D.Dispatch(ctx, t.Target, t)
		if err != nil || x.Task.TaskID != id || x.Task.Target != t.Target || !x.ValidAck() || x.Rev == 0 {
			s.L.Mark(id, "DISPATCH_UNKNOWN", "unconfirmed", nil)
			return
		}
		s.L.Update(x)
		return
	}
	s.L.Mark(id, "FAILED", "NO_RESOURCE", log)
}

// Reconcile uses the same logical dispatcher for every transport. Never redispatch.
func (s *Scheduler) Reconcile(ctx context.Context) {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	pending := make(map[string]int)
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			next := make(map[string]int)
			for _, t := range s.L.Sweep() {
				attempts := pending[t.TaskID]
				next[t.TaskID] = attempts + 1
				if attempts >= 10 {
					continue
				}
				x, e := s.D.Resolve(ctx, t.Target, t.TaskID)
				if e != nil || x.Task.TaskID != t.TaskID || x.Task.Target != t.Target || !x.ValidAck() {
					continue
				}
				if !x.Accepted {
					x.Task = t
				}
				s.L.Update(x)
			}
			pending = next
		}
	}
}
