//go:build linux

package processlease

import (
	"testing"

	"triggerEngine/internal/nodeconfig"
)

func TestInstanceProofCannotBeReacquired(t *testing.T) {
	c := nodeconfig.Config{RunDir: t.TempDir(), Namespace: "lease"}
	id := "0123456789abcdef0123456789abcdef"
	f, err := Hold(c, id)
	if err != nil {
		t.Fatal(err)
	}
	if known, held, err := State(c, id); err != nil || !known || !held {
		t.Fatalf("live proof %v %v %v", known, held, err)
	}
	_ = f.Close()
	if known, held, err := State(c, id); err != nil || !known || held {
		t.Fatalf("dead proof %v %v %v", known, held, err)
	}
	if f, err := Hold(c, id); err == nil {
		_ = f.Close()
		t.Fatal("old instance ID reused")
	}
}
