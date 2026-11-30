//go:build windows

package resource_test

import (
	"testing"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/timing"
)

func TestWindowsEnvironment(t *testing.T) {
	probe := resource.NewSystem(timing.System{})
	snapshot, err := probe.Read(t.Context(), config.Domain{DiskPath: t.TempDir()},
		contract.FunctionInfo{Resource: contract.ResourceSpec{DiskMB: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Source != "windows-host" || snapshot.CPULimit <= 0 ||
		snapshot.CPUAvailable < 0 || snapshot.CPUAvailable > snapshot.CPULimit ||
		snapshot.MemoryLimit == 0 || snapshot.MemoryAvailable > snapshot.MemoryLimit ||
		snapshot.DiskAvailable == 0 {
		t.Fatalf("invalid Windows snapshot: %+v", snapshot)
	}
}
