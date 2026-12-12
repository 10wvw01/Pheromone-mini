package node

import (
	"reflect"
	"testing"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/queue"
)

// TestLoadReportFreshnessSequenceAndReadiness 验证负载报告的时效、序号和可路由状态。
// 参数：t 为测试上下文，用于断言及清理。
func TestLoadReportFreshnessSequenceAndReadiness(t *testing.T) {
	now, err := ipc.MonotonicRawNowNS()
	if err != nil {
		t.Fatal(err)
	}
	entry := &registration{
		state: StateNotReady, registered: true,
		output: queue.QueueDescriptor{QueueState: queue.QueueStateActive, SubscriptionState: queue.SubscriptionStateUnsubscribed},
	}
	s := scheduler{bootID: "boot", queueReady: true, processes: map[string]*registration{"process": entry}}
	report := LoadReport{
		ProcessID: "process", NodeBootID: "boot", Sequence: 10, SampledAtMonotonicRawNS: now,
		CPUAvailableCores: 2, MemoryAvailableBytes: 64 << 20,
		CPUResourceDomainIDs: []string{"shared-cpu"}, MemoryResourceDomainIDs: []string{"shared-memory"},
	}
	expect := func(input LoadReport, want string) {
		t.Helper()
		got, err := s.report(input)
		if err != nil || got.Status != want {
			t.Fatalf("report = %+v, %v; want %s", got, err, want)
		}
	}
	expect(report, "ACCEPTED")
	if entry.state != StateNotReady {
		t.Fatal("target became eligible without an Output consumer")
	}
	entry.output.SubscriptionState = queue.SubscriptionStateSubscribed
	s.updateEligibility("process", entry, now)
	if entry.state != StateReady {
		t.Fatal("fresh target did not become READY")
	}
	expect(report, "DUPLICATE")
	conflict := report
	conflict.CPUAvailableCores++
	expect(conflict, "SEQUENCE_CONFLICT")
	old := report
	old.Sequence--
	expect(old, "STALE")
	future := report
	future.Sequence++
	future.SampledAtMonotonicRawNS += uint64(time.Hour)
	expect(future, "INVALID_REPORT")
	wrongBoot := report
	wrongBoot.NodeBootID = "a different boot"
	expect(wrongBoot, "INVALID_REPORT")
	s.updateEligibility("process", entry, now+uint64(201*time.Millisecond))
	if entry.state != StateNotReady || !reflect.DeepEqual(entry.report, report) {
		t.Fatalf("invalid report changed prior sample or STALE target remained READY: %+v", entry)
	}
}

// TestCandidateOrderingAndHistoricalSource 验证路由候选顺序与历史来源处理。
// 参数：t 为测试上下文，用于断言及清理。
func TestCandidateOrderingAndHistoricalSource(t *testing.T) {
	now, err := ipc.MonotonicRawNowNS()
	if err != nil {
		t.Fatal(err)
	}
	s := scheduler{processes: make(map[string]*registration)}
	add := func(id string, cpu float64, mib uint64, timestamp uint64) {
		s.processes[id] = &registration{
			state: StateReady, registered: true, output: queue.QueueDescriptor{OwnerProcessID: id},
			report: LoadReport{CPUAvailableCores: cpu, MemoryAvailableBytes: mib << 20, SampledAtMonotonicRawNS: timestamp,
				CPUResourceDomainIDs: []string{"same-cpu"}, MemoryResourceDomainIDs: []string{"same-memory"}},
		}
	}
	add("source", 100, 800, now)
	add("a", 4, 64, now)
	add("b", 2, 128, now)
	add("c", 8, 16, now)
	add("low", 100, 1, now)
	add("stale", 100, 1000, now-uint64(time.Second))
	order := func(cursor string, requirement contract.ResourceSpec) []string {
		var result []string
		for _, candidate := range s.candidates(queue.ForwardTask{SourceProcessID: "source"}, requirement, cursor) {
			result = append(result, candidate.output.OwnerProcessID)
		}
		return result
	}
	requirement := contract.ResourceSpec{CPUCores: 1, MemoryMB: 8}
	if got := order("", requirement); !reflect.DeepEqual(got, []string{"a", "b", "c"}) {
		t.Fatalf("minimum ratio order = %v", got)
	}
	if got := order("b", requirement); !reflect.DeepEqual(got, []string{"a", "c", "b"}) {
		t.Fatalf("round-robin tie order = %v", got)
	}
	if got := order("", contract.ResourceSpec{MemoryMB: 8}); !reflect.DeepEqual(got, []string{"b", "a", "c"}) {
		t.Fatalf("zero CPU dimension order = %v", got)
	}
	source := s.processes["source"]
	source.registered = false
	if reason, wait := s.sourceRouteState("source"); reason != "" || !wait {
		t.Fatalf("historical source reason=%q wait=%t", reason, wait)
	}
	source.registered = true
	if reason, wait := s.sourceRouteState("source"); reason != "" || wait {
		t.Fatalf("re-registered source reason=%q wait=%t", reason, wait)
	}
	source.exited = true
	if reason, _ := s.sourceRouteState("source"); reason != ReasonSourceExited {
		t.Fatalf("dead historical source reason=%q", reason)
	}
}
