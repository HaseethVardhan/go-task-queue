package task

import (
	"encoding/json"
	"time"
)

type Status = string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusRetryWait  Status = "retry_wait"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
)

type Task struct {
	ID            string          `json:"id"`
	Type          string          `json:"type"`
	Payload       json.RawMessage `json:"payload"`
	Status        Status          `json:"status"`
	Attempts      int             `json:"attempts"`
	AvailableAt   time.Time       `json:"available_at"`
	LastError     *string         `json:"last_error,omitempty"`
	LastAttemptAt *time.Time      `json:"last_attempt_at,omitempty"`
}
