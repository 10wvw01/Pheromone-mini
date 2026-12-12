package ipc

import (
	"context"
	"log/slog"
)

// Trace 写入带单调时钟时间戳的 Debug 诊断日志。
func Trace(logger *slog.Logger, message string, attrs ...any) {
	timedLog(logger, slog.LevelDebug, message, attrs...)
}

// ControlEvent 写入验收或压测控制器必须观察的带时间戳事件。
func ControlEvent(logger *slog.Logger, message string, attrs ...any) {
	timedLog(logger, slog.LevelInfo, message, attrs...)
}

// timedLog 仅在指定级别启用时读取时钟并记录事件。
func timedLog(logger *slog.Logger, level slog.Level, message string, attrs ...any) {
	ctx := context.Background()
	if !logger.Enabled(ctx, level) {
		return
	}
	now, err := MonotonicRawNowNS()
	if err != nil {
		return
	}
	logger.Log(ctx, level, message, append(attrs, "monotonic_raw_ns", now)...)
}
