package logging

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
)

// Standardized structured log field keys.
const (
	FieldTaskID     = "task_id"
	FieldTaskType   = "task_type"
	FieldWorkerID   = "worker_id"
	FieldAttempt    = "attempt"
	FieldDurationMs = "duration_ms"
	FieldError      = "error"
)

// ParseLevel parses a textual log level (debug, info, warn/warning, error).
func ParseLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid log level %q", raw)
	}
}

// New returns a JSON structured logger at INFO level writing to w (defaults to os.Stdout).
func New(w io.Writer) *slog.Logger {
	return NewWithLevel(w, slog.LevelInfo)
}

// NewWithLevel returns a JSON structured logger at the specified level writing to w (defaults to os.Stdout).
func NewWithLevel(w io.Writer, level slog.Level) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
	}))
}
