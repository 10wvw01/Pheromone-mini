package scheduler

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync/atomic"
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
		x, err := s.D.Dispatch(ctx, t.Target, t)
		if err != nil || x.Task.TaskID != id || x.Task.Target != t.Target || (!x.Accepted && x.State != "REJECTED") || x.Rev == 0 {
			s.L.Mark(id, "DISPATCH_UNKNOWN", "unconfirmed", nil)
			return
		}
		s.L.Update(x)
		return
	}
	s.L.Mark(id, "FAILED", "NO_RESOURCE", log)
}
