package storage

import (
	"context"
	"encoding/json"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

// QueueStats captures a point-in-time snapshot of queue depths and oldest eligible pending age.
type QueueStats struct {
	Pending                 int
	Processing              int
	RetryWait               int
	OldestPendingAgeSeconds float64
}

// TaskRepository defines the persistence and queue-coordination contract implemented by all storage backends.
type TaskRepository interface {
	Create(ctx context.Context, t task.Task) error
	CreateOrGet(ctx context.Context, t task.Task) (task.Task, bool, error)
	GetByID(ctx context.Context, id string) (task.Task, error)
	ListFailed(ctx context.Context, limit, offset int) ([]task.Task, error)
	GetFailedByID(ctx context.Context, id string) (task.Task, error)
	RetryFailed(ctx context.Context, id string) (task.Task, error)
	ClaimNext(ctx context.Context, workerID string, leaseDuration time.Duration) (task.Task, bool, error)
	RenewLease(ctx context.Context, id string, workerID string, fencingToken int64, leaseDuration time.Duration) error
	Complete(ctx context.Context, id string, workerID string, fencingToken int64) error
	Fail(ctx context.Context, id string, workerID string, fencingToken int64, lastError ...string) error
	ScheduleRetry(ctx context.Context, id string, workerID string, fencingToken int64, availableAt time.Time, lastError string) error
	RecordEmailDelivery(ctx context.Context, taskID, idempotencyKey string, payload json.RawMessage) (bool, error)
	GetQueueStats(ctx context.Context) (QueueStats, error)
}
