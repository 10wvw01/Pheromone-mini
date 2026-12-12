//go:build linux

package ipc

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

// TestTraceLogLevels 验证 Info 只保留控制事件，Debug 同时保留诊断。
func TestTraceLogLevels(t *testing.T) {
	for _, level := range []slog.Level{slog.LevelInfo, slog.LevelDebug} {
		t.Run(level.String(), func(t *testing.T) {
			var output bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: level}))
			Trace(logger, "diagnostic")
			ControlEvent(logger, "controller")
			want := []string{"controller"}
			if level == slog.LevelDebug {
				want = []string{"diagnostic", "controller"}
			}
			lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte("\n"))
			if len(lines) != len(want) {
				t.Fatalf("logged %d events, want %d", len(lines), len(want))
			}
			for i, line := range lines {
				var event struct {
					Message string `json:"msg"`
					Time    uint64 `json:"monotonic_raw_ns"`
				}
				if err := json.Unmarshal(line, &event); err != nil || event.Message != want[i] || event.Time == 0 {
					t.Fatalf("event %s, want %q with timestamp, decode error %v", line, want[i], err)
				}
			}
		})
	}
}

// BenchmarkStructuredTrace 测量结构化 IPC 跟踪的开销。
// 参数：b 为基准测试上下文。
func BenchmarkStructuredTrace(b *testing.B) {
	for _, test := range []struct {
		name  string
		level slog.Level
	}{
		{"disabled", slog.LevelInfo},
		{"json_file", slog.LevelDebug},
	} {
		b.Run(test.name, func(b *testing.B) {
			file, err := os.OpenFile(filepath.Join(b.TempDir(), "trace.log"), os.O_CREATE|os.O_WRONLY, 0600)
			if err != nil {
				b.Fatal(err)
			}
			defer file.Close()
			logger := slog.New(slog.NewJSONHandler(file, &slog.HandlerOptions{Level: test.level}))
			b.ReportAllocs()
			for b.Loop() {
				Trace(logger, "Node Input received", "task_id", "process-epoch:42", "session_id", "example-session",
					"data_addr", "mock://batch/example", "delivery_id", "1:0:1:1", "queue_id", "pq://v1/task-input")
			}
		})
	}
}
