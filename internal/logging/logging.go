// Package logging configures the structured log shared by the three processes.
package logging

import (
	"log/slog"
	"os"
)

// Configure installs the process logger. PHEROMONE_LOG_LEVEL overrides the default
// level. The legacy debug flag applies only when the environment is unset.
func Configure(legacyDebug bool) error {
	level := slog.LevelInfo
	if value := os.Getenv("PHEROMONE_LOG_LEVEL"); value != "" {
		if err := level.UnmarshalText([]byte(value)); err != nil {
			return err
		}
	} else if legacyDebug {
		level = slog.LevelDebug
	}
	var handler slog.Handler = slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	if os.Getenv("PHEROMONE_DEFER_CHAIN_DIAGNOSTICS") == "1" {
		var err error
		handler, err = installDeferredDiagnostics(handler)
		if err != nil {
			return err
		}
	}
	slog.SetDefault(slog.New(handler).With("pid", os.Getpid()))
	return nil
}
