//go:build !linux

package logging

import (
	"errors"
	"log/slog"
)

func installDeferredDiagnostics(_ slog.Handler) (slog.Handler, error) {
	return nil, errors.New("deferred chain diagnostics require Linux")
}
