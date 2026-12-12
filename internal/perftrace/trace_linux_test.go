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
