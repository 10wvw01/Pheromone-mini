package trigger

import (
	"sync/atomic"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
	"triggerEngine/pkg/taskapi"
)

type Rule struct {
	App      string
	Def      c.FunctionDefinition
	Artifact c.Artifact
}
type Snapshot struct {
	ByName    map[string]map[string][]Rule
	Immediate map[string][]Rule
}
type Index struct{ current atomic.Pointer[Snapshot] }

// Install transfers ownership of a complete, immutable generation.
func (i *Index) Install(s *Snapshot) { i.current.Store(s) }
func (i *Index) Match(e c.Event) (tasks []c.TaskInstance) {
	s := i.current.Load()
	if s == nil {
		return nil
	}
	rules := s.ByName[e.Bucket][e.Key]
	if len(rules) == 0 {
		rules = s.Immediate[e.Bucket]
	}
	e.T[6] = timing.Stamp()
	for _, r := range rules {
		t := c.TaskInstance{Trace: e.Trace, Definition: r.Def, Artifact: r.Artifact, TaskContext: taskapi.TaskContext{TaskID: c.ID(), AppName: r.App, FuncName: r.Def.Func, EventID: e.EventID, SessionID: e.SessionID, Bucket: e.Bucket, Key: e.Key, DataRef: e.DataRef}}
		t.T[7] = timing.Stamp()
		tasks = append(tasks, t)
	}
	return
}
