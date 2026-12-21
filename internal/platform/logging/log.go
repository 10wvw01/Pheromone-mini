package logging

import (
	"log/slog"
	"os"
)

// Configure enables structured diagnostics separately from benchmark collection.
func Configure() {
	level := slog.LevelWarn
	if os.Getenv("DIAGNOSTIC") == "1" {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
}
