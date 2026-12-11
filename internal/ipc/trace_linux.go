package ipc

import (
	"context"
	"log/slog"
	"os"
)

var hotPathDebug = os.Getenv("PHEROMONE_HOTPATH_DEBUG") != "0"

// HotPathDebug permits diagnostic logging before callers build log fields.
// Control events and operational errors use their existing logging path.
func HotPathDebug() bool { return hotPathDebug }

// Trace records an optional diagnostic event in the node-wide clock domain.
func Trace(logger *slog.Logger, message string, attrs ...any) {
	ctx := context.Background()
	if !logger.Enabled(ctx, slog.LevelDebug) {
		return
	}
	now, err := MonotonicRawNowNS()
	if err != nil {
		return
	}
	logger.DebugContext(ctx, message, append(attrs, "monotonic_raw_ns", now)...)
}
