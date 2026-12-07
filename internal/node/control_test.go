//go:build linux

package node

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/nodeconfig"
)

func TestControlIPC(t *testing.T) {
	c := nodeconfig.Config{
		Namespace: "test", RunDir: t.TempDir(), Processes: []string{"p1", "p2"},
		QueueCapacity: 8, QueueMaxBytes: 2048, JournalCapacity: 8,
		HeartbeatMS: 100, HeartbeatTTLMS: 2000, LoadTTLMS: 500,
	}
	// Keep the socket path short on Linux CI.
	c.RunDir = filepath.Clean(c.RunDir)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- RunControl(ctx, c) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("control shutdown timed out")
		}
	})
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, err := Call(ctx, c.NodeSocket(), Request{Op: "register", ID: "p1", Instance: "i1"})
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	_, err := Call(ctx, c.NodeSocket(), Request{Op: "load", ID: "p1", Instance: "i1", Load: Load{CPUAvailable: 1, MemoryAvailable: 64 << 20, PoolIdle: [4]int{1}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := Call(ctx, c.NodeSocket(), Request{Op: "candidates", Resource: contract.ResourceSpec{CPUCores: 0.1, MemoryMB: 16}})
	if err != nil || len(got.Candidates) != 1 || got.Candidates[0].ID != "p1" {
		t.Fatalf("candidates=%+v err=%v", got, err)
	}
	if _, err := Call(ctx, c.NodeSocket(), Request{Op: "heartbeat", ID: "p1", Instance: "old"}); err == nil {
		t.Fatal("old instance heartbeat accepted")
	}
}
