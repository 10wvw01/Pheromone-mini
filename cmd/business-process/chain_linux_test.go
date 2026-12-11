//go:build linux

package main

import "testing"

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
