package taskstate

import c "triggerEngine/pkg/contract"

type Record struct {
	c.DispatchResult
	Reflected bool
	Finished  int64
	Decision  []string
}

func (r *Record) Merge(x c.DispatchResult, now int64) bool {
	if r.Done() || r.Task.Target != x.Task.Target || x.Rev <= r.Rev || x.Task.TaskID != r.Task.TaskID {
		return false
	}
	if x.State == "REJECTED" {
		if r.Accepted {
			return false
		}
		x.State = "FAILED"
	}
	x.Task.Definition = r.Task.Definition
	r.DispatchResult = x
	if x.Done() {
		r.Finished = now
	}
	return true
}
