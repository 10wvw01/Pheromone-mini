package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestDeferredDiagnostics(t *testing.T) {
	var out bytes.Buffer
	buffer := &diagnosticBuffer{}
	handler := &diagnosticHandler{next: slog.NewJSONHandler(&out, nil), buffer: buffer}
	logger := slog.New(handler).With("pid", 42).WithGroup("fields")
	if !buffer.begin(4) || buffer.begin(4) {
		t.Fatal("invalid capture transition")
	}
	domains := []string{"cpu0"}
	at := time.Unix(123, 456)
	record := slog.NewRecord(at, slog.LevelInfo, "Chain cached snapshot", 0)
	record.AddAttrs(slog.Any("domains", domains), slog.Uint64("monotonic_raw_ns", 100))
	if err := logger.Handler().Handle(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	domains[0] = "mutated"
	logger.Info("POOL_NO_CAPACITY", "task_id", "C")
	logger.Warn("RESOURCE_INSUFFICIENT")
	logger.Info("Chain terminal completed")
	if strings.Contains(out.String(), "Chain cached snapshot") || strings.Contains(out.String(), "POOL_NO_CAPACITY") || !strings.Contains(out.String(), "Chain terminal completed") || !strings.Contains(out.String(), "WARN") {
		t.Fatalf("wrong live output: %s", out.String())
	}
	rows, dropped, ok := buffer.end()
	if !ok || dropped != 0 || len(rows) != 2 || buffer.active.Load() {
		t.Fatalf("bad capture: %v %d %d", ok, dropped, len(rows))
	}
	out.Reset()
	for _, row := range rows {
		if err := row.handler.write(context.Background(), row.record); err != nil {
			t.Fatal(err)
		}
	}
	var first map[string]any
	if err := json.NewDecoder(&out).Decode(&first); err != nil {
		t.Fatal(err)
	}
	fields := first["fields"].(map[string]any)
	if first["pid"] != float64(42) || fields["domains"].([]any)[0] != "cpu0" || fields["monotonic_raw_ns"] != float64(100) || first["time"] != at.Format(time.RFC3339Nano) {
		t.Fatalf("capture changed original evidence: %v", first)
	}
}

func TestDeferredDiagnosticsOverflow(t *testing.T) {
	var out bytes.Buffer
	buffer := &diagnosticBuffer{}
	handler := &diagnosticHandler{next: slog.NewJSONHandler(&out, nil), buffer: buffer}
	logger := slog.New(handler)
	buffer.begin(1)
	logger.Info("POOL_NO_CAPACITY")
	logger.Info("RESOURCE_INSUFFICIENT")
	entries, dropped, ok := buffer.end()
	if !ok || len(entries) != 1 || dropped != 1 || out.Len() != 0 {
		t.Fatal("overflow must be explicit and must not fall back to timed output")
	}
	logger.Info("POOL_NO_CAPACITY")
	if out.Len() == 0 {
		t.Fatal("normal output was not restored")
	}
}
