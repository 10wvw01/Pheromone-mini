package engine_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/engine"
	"triggerEngine/internal/resource"
)

// TestDeploymentConfigBarrier 验证部署要求的应用全部初始化后才启用调度。
// 参数：t 为测试上下文，用于断言及清理。
func TestDeploymentConfigBarrier(t *testing.T) {
	body := string(mustReadConfig(t))
	first := writeConfig(t, body)
	second := writeConfig(t, strings.ReplaceAll(body, "smc_demo", "other"))
	var enqueued int
	r := engine.New(engine.Dependencies{
		AppConfigPaths: []string{first, second},
		Pool: poolFunc(func(contract.TaskInvocation) contract.EnqueueResult {
			enqueued++
			return contract.EnqueueAccepted
		}),
		Probe: probeFunc(func(context.Context, config.Domain, contract.FunctionInfo) (resource.Snapshot, error) {
			return resource.Snapshot{CPUAvailable: 8, MemoryAvailable: 1 << 30}, nil
		}),
	})
	defer r.Close()

	event := contract.DataReadyEvent{AppName: "smc_demo", Bucket: "b_input", Key: "ready", SessionID: "s", DataAddr: "mock://data/barrier"}
	assertCode(t, r.Notify(event, contract.FunctionIdentity{}), contract.ErrNotInitialized)
	assertCode(t, r.Init(filepath.Join(t.TempDir(), "unexpected.json")), contract.ErrInvalidConfig)
	assertCode(t, r.Init(first), 0)
	assertCode(t, r.Notify(event, contract.FunctionIdentity{}), contract.ErrNotInitialized)
	if _, err := r.ConfigDigest(); err == nil {
		t.Fatal("published digest before all required apps initialized")
	}
	assertCode(t, r.Init(first), contract.ErrInvalidConfig)
	assertCode(t, r.Init(second), 0)
	want, err := config.AppConfigDigest([]string{second, first})
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.ConfigDigest()
	if err != nil || got != want {
		t.Fatalf("Local and Node digest differ: got %q want %q err=%v", got, want, err)
	}
	assertCode(t, r.Notify(event, contract.FunctionIdentity{}), 0)
	if enqueued != 1 {
		t.Fatalf("expected one accepted task, got %d", enqueued)
	}
}
