package workerpool

import (
	"context"
	"errors"
	"testing"
	c "triggerEngine/pkg/contract"
	"triggerEngine/pkg/taskapi"
)

type loader bool

func (l loader) Load(context.Context, *c.TaskInstance) (taskapi.TaskFunc, error) {
	return func(context.Context, taskapi.TaskContext, taskapi.DataSDK) error {
		if l {
			panic("test")
		}
		return errors.New("failure")
	}, nil
}

type state string

func (s *state) Change(_ c.TaskInstance, x, why string)            { *s = state(x) }
func (s *state) Claim(context.Context, int) (c.TaskInstance, bool) { return c.TaskInstance{}, false }
func TestPanicAndError(t *testing.T) {
	for _, l := range []loader{true, false} {
		var s state
		w := Worker{&s, l, func(string) taskapi.DataSDK { return nil }}
		w.execute(t.Context(), c.TaskInstance{})
		if s != "FAILED" {
			t.Fatal(s)
		}
	}
}
