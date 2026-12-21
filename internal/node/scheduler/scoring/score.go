package scoring

import c "triggerEngine/pkg/contract"

type Default struct{}

func (Default) Score(t c.TaskInstance, v []c.ProcessResourceView) (out []c.ScoredCandidate, err error) {
	n := t.Definition.Resource.Need()
	for _, p := range v {
		out = append(out, c.ScoredCandidate{RuntimeIdentity: p.RuntimeIdentity, Score: min(float64(p.Available.CPU)/float64(n.CPU), float64(p.Available.Memory)/float64(n.Memory))})
	}
	return
}
