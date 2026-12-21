package artifact

import (
	"bytes"
	"context"
	"io/fs"
	"os"
	"testing"
	c "triggerEngine/pkg/contract"
)

type memory map[string][]byte

func (m memory) Get(_ context.Context, b, k string) ([]byte, error) {
	v, ok := m[k]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return v, nil
}
func (m memory) Put(_ context.Context, b, k string, data []byte) error {
	m[k] = bytes.Clone(data)
	return nil
}
func TestImmutable(t *testing.T) {
	// A system shared library exercises the ELF check. Real Go plugins are tested separately.
	b, e := os.ReadFile("/lib/x86_64-linux-gnu/libc.so.6")
	if e != nil {
		t.Skip(e)
	}
	m := New(memory{})
	ctx := t.Context()
	p := c.Local()
	if _, e = m.Upload(ctx, "g", "a.so", p, []byte("bad")); e == nil {
		t.Fatal("non ELF")
	}
	if _, e = m.Upload(ctx, "g", "../a.so", p, b); e == nil {
		t.Fatal("path traversal")
	}
	a, e := m.Upload(ctx, "g", "a.so", p, b)
	if e != nil {
		t.Fatal(e)
	}
	if x, e := m.Upload(ctx, "g", "a.so", p, b); e != nil || x != a {
		t.Fatal("idempotence")
	}
	if _, e = m.Upload(ctx, "g", "a.so", p, append(b, 1)); e == nil || e.Error() != "ARTIFACT_CONFLICT" {
		t.Fatal("overwrite")
	}
	if x, e := m.Get(ctx, "g", "a.so"); e != nil || x != a {
		t.Fatal("manifest")
	}
}
