package perftrace

import (
	"testing"
)

// BenchmarkMonotonicRaw 测量原始单调时钟的读取开销。
// 参数：b 为基准测试上下文。
func BenchmarkMonotonicRaw(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, err := rawNow(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkTrace 测量跟踪阶段的记录开销。
// 参数：b 为基准测试上下文。
func BenchmarkTrace(b *testing.B) {
	for _, name := range []string{"disabled", "record_only", "main", "detail"} {
		b.Run(name, func(b *testing.B) {
			originalBuffer, originalMode := buffer, mode
			defer func() { buffer, mode = originalBuffer, originalMode }()
			buffer, mode = nil, "1"
			if name != "disabled" {
				buffer = &recorder{records: make([]Record, 1024)}
			}
			if name == "detail" {
				mode = "detail"
			}
			r := Record{TaskID: "sample-task", Session: "sample-session"}
			b.ReportAllocs()
			for b.Loop() {
				if buffer != nil && buffer.next.Load() == uint64(len(buffer.records)) {
					buffer.next.Store(0)
				}
				switch name {
				case "record_only":
					Save(1, "T01", r)
				case "detail":
					Mark("T01", r)
					Detail("D02.start", r)
					Detail("D02.end", r)
				default:
					Mark("T01", r)
					Detail("D02.start", r)
					Detail("D02.end", r)
				}
			}
		})
	}
}

// TestSaveBatch verifies identical records, skipped zero timestamps and
// overflow accounting in both recording modes.
func TestSaveBatch(t *testing.T) {
	originalBuffer, originalBatch := buffer, batchEnabled
	defer func() { buffer, batchEnabled = originalBuffer, originalBatch }()
	for _, enabled := range []bool{false, true} {
		buffer = &recorder{records: make([]Record, 2)}
		batchEnabled = enabled
		SaveBatch(Record{TaskID: "task"}, Stamp{1, "T01"}, Stamp{0, "skip"}, Stamp{2, "T02"}, Stamp{3, "T03"})
		if buffer.next.Load() != 3 || buffer.active.Load() != 0 ||
			buffer.records[0].At != 1 || buffer.records[0].Stage != "T01" ||
			buffer.records[1].At != 2 || buffer.records[1].Stage != "T02" ||
			buffer.records[1].TaskID != "task" {
			t.Fatalf("incorrect batch (enabled=%v): %+v", enabled, buffer.records)
		}
		buffer.stopped.Store(true)
		SaveBatch(Record{}, Stamp{4, "late"})
		if buffer.next.Load() != 3 {
			t.Fatal("recorded after stop")
		}
	}
}

func BenchmarkSaveBatch(b *testing.B) {
	for _, tc := range []struct {
		name    string
		enabled bool
	}{{"individual", false}, {"batch", true}} {
		b.Run(tc.name, func(b *testing.B) {
			originalBuffer, originalBatch := buffer, batchEnabled
			defer func() { buffer, batchEnabled = originalBuffer, originalBatch }()
			buffer = &recorder{records: make([]Record, 1024)}
			batchEnabled = tc.enabled
			r := Record{TaskID: "task", Session: "session"}
			b.ReportAllocs()
			for b.Loop() {
				if buffer.next.Load() > 1018 {
					buffer.next.Store(0)
				}
				SaveBatch(r, Stamp{1, "start"}, Stamp{2, "lock"}, Stamp{3, "acquired"}, Stamp{4, "T21"}, Stamp{5, "signal"})
			}
		})
	}
}

// TestMainCapturePolicy ensures the low-noise mode does not store auxiliary
// records, while legacy mode retains them for existing reports.
func TestMainCapturePolicy(t *testing.T) {
	originalBuffer, originalMode, originalBatch := buffer, mode, batchEnabled
	defer func() { buffer, mode, batchEnabled = originalBuffer, originalMode, originalBatch }()
	for _, batch := range []bool{false, true} {
		buffer = &recorder{records: make([]Record, 8)}
		mode, batchEnabled = "main", batch
		if Detailed() || AuxiliaryNow() != 0 || CaptureStage("D03.lock_request") || CaptureStage("T00") || CaptureStage("T26") || CaptureStage("T1x") {
			t.Fatal("main mode permits auxiliary recording")
		}
		if !CaptureStage("T01") || !CaptureStage("T25") || !CaptureStage("queue.shared.attached") {
			t.Fatal("required main or deployment stage missing")
		}
		Mark("D15.finished", Record{})
		Save(1, "D14.call", Record{})
		SaveBatch(Record{TaskID: "task"}, Stamp{1, "T01"}, Stamp{2, "D03.signaled"}, Stamp{3, "T25"})
		if buffer.next.Load() != 2 || buffer.records[0].Stage != "T01" || buffer.records[1].Stage != "T25" {
			t.Fatal("main mode did not preserve exactly the requested boundaries")
		}
		mode = "1"
		Save(4, "D15.finished", Record{})
		if buffer.next.Load() != 3 {
			t.Fatal("legacy auxiliary capture regressed")
		}
	}
}
