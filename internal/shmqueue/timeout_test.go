//go:build linux

package shmqueue

import (
	"errors"
	"testing"
	"time"
)

func TestWriteTimeoutIncludesCrossProcessLock(t *testing.T) {
	q, name := newTestQueue(t, 8, 128)
	cmd, scanner := startHelper(t, "crash-writing", name)
	waitHelperReady(t, scanner)
	defer killHelper(t, cmd)
	start := time.Now()
	if err := q.Write([]byte("blocked"), 35*time.Millisecond); !errors.Is(err, ErrTimeout) {
		t.Fatalf("expected lock timeout, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
		t.Fatalf("lock timeout exceeded: %s", elapsed)
	}
}
