package task

import (
	"encoding/json"
	"errors"
	"time"
)

const (
	DefaultLeaseDuration     = 30 * time.Second
	DefaultHeartbeatInterval = 10 * time.Second
)

var (
	ErrLeaseLost           = errors.New("task lease lost")
	ErrIdempotencyConflict = errors.New("idempotency key reused with different payload")
	ErrTaskNotFailed       = errors.New("task is not in failed state")
	ErrTaskNotFound        = errors.New("task not found")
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
	ID             string          `json:"id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	Status         Status          `json:"status"`
	Attempts       int             `json:"attempts"`
	AvailableAt    time.Time       `json:"available_at"`
	LastError      *string         `json:"last_error,omitempty"`
	LastAttemptAt  *time.Time      `json:"last_attempt_at,omitempty"`
	WorkerID       *string         `json:"worker_id,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	FencingToken   int64           `json:"fencing_token,omitempty"`
	CreatedAt      *time.Time      `json:"created_at,omitempty"`
	CompletedAt    *time.Time      `json:"completed_at,omitempty"`
}
