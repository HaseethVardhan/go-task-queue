package logging

import (
	"io"
	"log/slog"
	"os"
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

// New returns a JSON structured logger writing to w (defaults to os.Stdout).
func New(w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
}
