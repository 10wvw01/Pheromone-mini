//go:build linux

package main

import (
	"testing"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/resource"
)

// TestChainSum 验证链路求和负载的计算结果。
// 参数：t 为测试上下文，用于断言及清理。
func TestChainSum(t *testing.T) {
	if got := chainSum(chainSumLimit); got != 200010000 {
		t.Fatalf("chainSum(%d) = %d, want 200010000", chainSumLimit, got)
	}
	if got := chainSum(3); got != 6 {
		t.Fatalf("chainSum(3) = %d, want 6", got)
	}
	var result int64 = 10
	for i := 0; i < 4; i++ {
		result += chainSum(chainSumLimit)
	}
	if result != 800040010 {
		t.Fatalf("chain result = %d, want 800040010", result)
	}
}

// TestRootCauseDelayAppliesOnlyToMeasuredPublisherInputs keeps the intervention outside T02→T03.
func TestRootCauseDelayAppliesOnlyToMeasuredPublisherInputs(t *testing.T) {
	for bucket, want := range map[string]bool{
		"input": true, "c_result": true, "a_result": false, "b_result": false, "d_result": false,
	} {
		if got := rootCauseDelayApplies(bucket); got != want {
			t.Fatalf("rootCauseDelayApplies(%q) = %v, want %v", bucket, got, want)
		}
	}
}

// TestChainQuotaAdmission covers the CPU routing matrix without a fixture override.
// Real cgroup evidence is checked separately by the Linux E2E controller.
func TestChainQuotaAdmission(t *testing.T) {
	for _, tc := range []struct {
		name      string
		available float64
		required  float64
		want      string
	}{
		{"A-P1", 0.4, 0.2, ""},
		{"B-P1-idle", 0.4, 0.6, "cpu"},
		{"B-P1-busy", 0.3, 0.6, "cpu"},
		{"B-P2", 0.8, 0.6, ""},
		{"B-P2-insufficient", 0.5, 0.6, "cpu"},
		{"C-P2", 0.8, 0.2, ""},
		{"C-P1", 0.4, 0.2, ""},
		{"D-P1", 0.4, 0.2, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resource.Evaluate(contract.ResourceSpec{CPUCores: tc.required, MemoryMB: 8},
				resource.Snapshot{CPUAvailable: tc.available, MemoryAvailable: 256 * 1024 * 1024})
			if err != nil || got != tc.want {
				t.Fatalf("Evaluate = %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}
