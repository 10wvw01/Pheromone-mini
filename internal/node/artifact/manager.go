package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"strings"
	"sync"
	c "triggerEngine/pkg/contract"
)

const bucket = "task-artifacts"

var name = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_-]{0,126}$")

func Valid(g, so string) bool {
	return name.MatchString(g) && strings.HasSuffix(so, ".so") && name.MatchString(strings.TrimSuffix(so, ".so"))
}

type Store interface {
	Get(context.Context, string, string) ([]byte, error)
	Put(context.Context, string, string, []byte) error
}
type Manager struct {
	mu sync.Mutex
	s  Store
}

func New(s Store) *Manager { return &Manager{s: s} }
func (m *Manager) Get(ctx context.Context, g, n string) (a c.Artifact, e error) {
	if !Valid(g, n) {
		return a, errors.New("INVALID_ARGUMENT")
	}
	b, e := m.s.Get(ctx, bucket, g+"/"+n+"/manifest.json")
	if e != nil {
		return a, e
	}
	e = json.Unmarshal(b, &a)
	if e == nil && (a.Platform != c.Local() || a.Bucket != bucket || len(a.SHA) != 64 || a.Key != g+"/"+n+"/"+a.SHA+"/"+n || a.Size <= 0) {
		e = errors.New("ARTIFACT_CORRUPTED")
	}
	if e == nil {
		data, err := m.s.Get(ctx, bucket, a.Key)
		if err != nil {
			return a, err
		}
		if int64(len(data)) != a.Size || fmt.Sprintf("%x", sha256.Sum256(data)) != a.SHA {
			return a, errors.New("ARTIFACT_CORRUPTED")
		}
	}
	return
}
func (m *Manager) Upload(ctx context.Context, g, n string, p c.Platform, b []byte) (a c.Artifact, e error) {
	if !Valid(g, n) || p != c.Local() || len(b) > 128<<20 {
		return a, errors.New("INVALID_ARGUMENT")
	}
	f, e := elf.NewFile(bytes.NewReader(b))
	if e != nil || f.Type != elf.ET_DYN || f.Machine.String() != map[string]string{"amd64": "EM_X86_64", "arm64": "EM_AARCH64"}[p.Arch] {
		return a, errors.New("INVALID_ELF")
	}
	h := fmt.Sprintf("%x", sha256.Sum256(b))
	m.mu.Lock()
	defer m.mu.Unlock()
	old, e := m.Get(ctx, g, n)
	if e == nil {
		if old.SHA != h {
			return a, errors.New("ARTIFACT_CONFLICT")
		}
		return old, nil
	}
	if old.Key != "" || !errors.Is(e, fs.ErrNotExist) {
		return a, e
	}
	a = c.Artifact{Platform: p, SHA: h, Key: g + "/" + n + "/" + h + "/" + n, Size: int64(len(b)), Bucket: bucket, ID: g + "/" + n + "/" + h}
	if e = m.s.Put(ctx, bucket, a.Key, b); e != nil {
		return a, e
	}
	raw, _ := json.Marshal(a)
	return a, m.s.Put(ctx, bucket, g+"/"+n+"/manifest.json", raw)
}
