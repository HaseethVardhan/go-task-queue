package logging_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/HaseethVardhan/go-task-queue/internal/logging"
)

func TestNew_EmitsJSONStructuredLogs(t *testing.T) {
	var buf bytes.Buffer
	logger := logging.New(&buf)

	logger.Info("Task submitted",
		slog.String(logging.FieldTaskID, "task-1"),
		slog.String(logging.FieldTaskType, "email.send"),
	)

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("unmarshal log output: %v\nraw: %s", err, buf.String())
	}

	if entry["level"] != "INFO" {
		t.Errorf("level = %v, want INFO", entry["level"])
	}
	if entry["msg"] != "Task submitted" {
		t.Errorf("msg = %v, want 'Task submitted'", entry["msg"])
	}
	if entry[logging.FieldTaskID] != "task-1" {
		t.Errorf("task_id = %v, want task-1", entry[logging.FieldTaskID])
	}
	if entry[logging.FieldTaskType] != "email.send" {
		t.Errorf("task_type = %v, want email.send", entry[logging.FieldTaskType])
	}
}

func TestParseLevelAndNewWithLevel(t *testing.T) {
	tests := []struct {
		raw  string
		want slog.Level
	}{
		{raw: "debug", want: slog.LevelDebug},
		{raw: "INFO", want: slog.LevelInfo},
		{raw: "warn", want: slog.LevelWarn},
		{raw: "warning", want: slog.LevelWarn},
		{raw: " error ", want: slog.LevelError},
	}

	for _, tc := range tests {
		got, err := logging.ParseLevel(tc.raw)
		if err != nil {
			t.Fatalf("ParseLevel(%q) error = %v", tc.raw, err)
		}
		if got != tc.want {
			t.Errorf("ParseLevel(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}

	if _, err := logging.ParseLevel("verbose"); err == nil {
		t.Fatal("ParseLevel(\"verbose\") expected error, got nil")
	}

	var buf bytes.Buffer
	logger := logging.NewWithLevel(&buf, slog.LevelWarn)
	logger.Info("ignored info")
	if buf.Len() != 0 {
		t.Fatalf("expected info log to be filtered at WARN level, got %q", buf.String())
	}
	logger.Warn("emitted warn")
	if buf.Len() == 0 {
		t.Fatal("expected warn log to be emitted at WARN level")
	}
}

func TestAsyncWriter_BatchesAndFlushesOnClose(t *testing.T) {
	var buf bytes.Buffer
	aw := logging.NewAsyncWriter(&buf)
	logger := logging.New(aw)

	logger.Info("first event", slog.String(logging.FieldTaskID, "t-1"))
	logger.Info("second event", slog.String(logging.FieldTaskID, "t-2"))

	if err := aw.Close(); err != nil {
		t.Fatalf("AsyncWriter.Close() error = %v", err)
	}

	out := buf.String()
	if !bytes.Contains([]byte(out), []byte("first event")) || !bytes.Contains([]byte(out), []byte("second event")) {
		t.Fatalf("expected both log events after Close(), got %q", out)
	}
}
