package pluginloader

import (
	"context"
	"errors"
	"strings"
	"testing"
	c "triggerEngine/pkg/contract"
)

type store bool

func (s store) Get(context.Context, string, string) ([]byte, error) {
	if s {
		return []byte("wrong"), nil
	}
	return nil, errors.New("missing")
}
func TestCorruptionAndMissing(t *testing.T) {
	x := c.TaskInstance{Artifact: c.Artifact{Platform: c.Local(), SHA: strings.Repeat("0", 64), Size: 5}}
	for _, s := range []store{true, false} {
		l := Loader{Dir: t.TempDir(), Store: s}
		_, e := l.Load(t.Context(), &x)
		if e == nil || s && e.Error() != "ARTIFACT_CORRUPTED" {
			t.Fatal(e)
		}
	}
	x.Artifact.ABI = "unsupported"
	if _, e := new(Loader).Load(t.Context(), &x); e == nil {
		t.Fatal("ABI")
	}
}
