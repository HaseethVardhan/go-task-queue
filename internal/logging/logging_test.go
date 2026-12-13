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
