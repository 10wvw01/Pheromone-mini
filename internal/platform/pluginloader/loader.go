package pluginloader

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"plugin"
	"sync"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
	"triggerEngine/pkg/taskapi"
)

type Store interface {
	Get(context.Context, string, string) ([]byte, error)
}
type cache struct {
	sync.Mutex
	p     *plugin.Plugin
	funcs map[string]taskapi.TaskFunc
}
type Loader struct {
	Dir     string
	Store   Store
	entries sync.Map
}

func (l *Loader) Load(ctx context.Context, t *c.TaskInstance) (taskapi.TaskFunc, error) {
	t.L[1] = timing.Stamp()
	a := t.Artifact
	if a.Platform != c.Local() || len(a.SHA) != 64 || filepath.Base(a.SHA) != a.SHA {
		return nil, errors.New("INVALID_FUNCTION_ABI")
	}
	v, _ := l.entries.LoadOrStore(a.SHA, &cache{})
	entry := v.(*cache)
	entry.Lock()
	defer entry.Unlock()
	n := t.Definition.Func
	if f := entry.funcs[n]; f != nil {
		return f, nil
	}
	if entry.p == nil {
		path := filepath.Join(l.Dir, a.SHA+".so")
		b, e := os.ReadFile(path)
		cold := os.IsNotExist(e)
		if cold {
			t.L[2] = timing.Stamp()
			b, e = l.Store.Get(ctx, a.Bucket, a.Key)
			t.L[3] = timing.Stamp()
		}
		if e != nil {
			return nil, fmt.Errorf("SO_DOWNLOAD_ERROR: %w", e)
		}
		if int64(len(b)) != a.Size || fmt.Sprintf("%x", sha256.Sum256(b)) != a.SHA {
			return nil, errors.New("ARTIFACT_CORRUPTED")
		}
		t.L[4] = timing.Stamp()
		if cold {
			if e = os.MkdirAll(l.Dir, 0700); e != nil {
				return nil, e
			}
			tmp := path + c.ID()
			defer os.Remove(tmp)
			if e = os.WriteFile(tmp, b, 0600); e != nil {
				return nil, e
			}
			if e = os.Rename(tmp, path); e != nil {
				return nil, e
			}
		}
		t.L[5] = timing.Stamp()
		entry.p, e = plugin.Open(path)
		t.L[6] = timing.Stamp()
		if e != nil {
			return nil, fmt.Errorf("SO_LOAD_ERROR: %w", e)
		}
		entry.funcs = map[string]taskapi.TaskFunc{}
	}
	sym, e := entry.p.Lookup(n)
	t.L[7] = timing.Stamp()
	if e != nil {
		return nil, errors.New("FUNCTION_NOT_FOUND")
	}
	f, ok := sym.(taskapi.TaskFunc)
	if !ok {
		return nil, errors.New("INVALID_FUNCTION_ABI")
	}
	entry.funcs[n] = f
	return f, nil
}
