package taskstate

import c "triggerEngine/pkg/contract"

type Record struct {
	c.DispatchResult
	Reflected bool     `json:"reflected"`
	Finished  int64    `json:"finished"`
	Decision  []string `json:"decision"`
}

func (r *Record) Merge(x c.DispatchResult, now int64) bool {
	if r.Done() || r.Task.Target != x.Task.Target || x.Rev <= r.Rev || x.Task.TaskID != r.Task.TaskID {
		return false
	}
	if x.State != "REJECTED" {
		rank := func(s string) int {
			switch s {
			case "QUEUED":
				return 1
			case "PREPARING":
				return 2
			case "RUNNING":
				return 3
			case "SUCCEEDED", "FAILED":
				return 4
			}
			return 0
		}
		if !x.Accepted || rank(x.State) == 0 || rank(x.State) < rank(r.State) {
			return false
		}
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
