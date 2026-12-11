//go:build linux

package ipc

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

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
