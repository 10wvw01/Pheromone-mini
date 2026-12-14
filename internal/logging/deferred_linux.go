//go:build linux

package logging

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func installDeferredDiagnostics(next slog.Handler) (slog.Handler, error) {
	buffer := &diagnosticBuffer{}
	handler := &diagnosticHandler{next: next, buffer: buffer}
	control := slog.New(next).With("pid", os.Getpid())
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGUSR1, syscall.SIGUSR2)
	go func() {
		var generation int
		for sig := range signals {
			switch sig {
			case syscall.SIGUSR1:
				if !buffer.begin(diagnosticCapacity) {
					control.Error("Chain diagnostic capture already active")
					continue
				}
				generation++
				control.Info("Chain diagnostic capture started", "generation", generation)
			case syscall.SIGUSR2:
				rows, dropped, ok := buffer.end()
				if !ok {
					control.Error("Chain diagnostic capture not active")
					continue
				}
				failures := 0
				for _, row := range rows {
					if err := row.handler.write(context.Background(), row.record); err != nil {
						failures++
					}
				}
				buffer.recycle(rows)
				control.Info("Chain diagnostic capture flushed", "generation", generation, "count", len(rows), "dropped", dropped, "write_failures", failures)
			}
		}
	}()
	return handler, nil
}
