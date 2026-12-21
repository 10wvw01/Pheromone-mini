package trigger

import (
	"sync"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
	"triggerEngine/pkg/taskapi"
)

type Rule struct {
	Group    string
	Def      c.Definition
	Artifact c.Artifact
}
type Index struct {
	mu    sync.RWMutex
	rules map[string][]Rule
}

func (i *Index) Install(m map[string][]Rule) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.rules == nil {
		i.rules = map[string][]Rule{}
	}
	for k, v := range m {
		i.rules[k] = v
	}
}
func (i *Index) Match(e c.Event) (tasks []c.TaskInstance) {
	i.mu.RLock()
	rules := i.rules[e.EventName]
	i.mu.RUnlock()
	e.T[6] = timing.Stamp()
	for _, r := range rules {
		t := c.TaskInstance{Trace: e.Trace, Definition: r.Def, Artifact: r.Artifact, TaskContext: taskapi.TaskContext{TaskID: c.ID(), GroupName: r.Group, TaskName: r.Def.Name, EventID: e.EventID, EventName: e.EventName, SessionID: e.SessionID, Bucket: e.Bucket, Key: e.Key, DataRef: e.DataRef}}
		t.T[7] = timing.Stamp()
		tasks = append(tasks, t)
	}
	return
}
