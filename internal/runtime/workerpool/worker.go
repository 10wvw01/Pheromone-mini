package workerpool

import (
	"context"
	"fmt"
	"log/slog"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
	"triggerEngine/pkg/taskapi"
)

type Loader interface {
	Load(context.Context, *c.TaskInstance) (taskapi.TaskFunc, error)
}
type Manager interface {
	Claim(context.Context, int) (c.TaskInstance, bool)
	Change(c.TaskInstance, string, string)
}
type Worker struct {
	Runtime Manager
	Loader  Loader
	SDK     func(string) taskapi.DataSDK
}

func (w Worker) Run(ctx context.Context, id int) {
	for {
		t, ok := w.Runtime.Claim(ctx, id)
		if !ok {
			return
		}
		w.execute(ctx, t)
	}
}
func (w Worker) execute(ctx context.Context, t c.TaskInstance) {
	var err error
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("panic: %v", v)
		}
		if t.T[17] != 0 && t.T[18] == 0 {
			t.T[18] = timing.Stamp()
		}
		slog.Debug("execution", "task", t.TaskID, "worker", t.WorkerID, "error", err)
		if err != nil {
			w.Runtime.Change(t, "FAILED", err.Error())
		} else {
			w.Runtime.Change(t, "SUCCEEDED", "")
		}
	}()
	f, err := w.Loader.Load(ctx, &t)
	if err != nil {
		return
	}
	t.T[16] = timing.Stamp()
	slog.Debug("loaded", "task", t.TaskID, "artifact", t.Artifact.ID)
	sdk := w.SDK(t.SessionID)
	w.Runtime.Change(t, "RUNNING", "")
	t.T[17] = timing.Stamp()
	err = f(ctx, t.TaskContext, sdk)
	t.T[18] = timing.Stamp()
}
