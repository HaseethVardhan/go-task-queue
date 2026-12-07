package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type TaskRepository struct {
	db *sql.DB
}

func NewTaskRepository(db *sql.DB) *TaskRepository {
	return &TaskRepository{db: db}
}

func (r *TaskRepository) Create(ctx context.Context, t task.Task) error {
	payload := t.Payload
	if payload == nil {
		payload = json.RawMessage(`{}`)
	}

	var err error
	if t.AvailableAt.IsZero() {
		_, err = r.db.ExecContext(
			ctx,
			`INSERT INTO tasks (id, type, payload)
			VALUES ($1, $2, $3)`,
			t.ID,
			t.Type,
			payload,
		)
	} else {
		_, err = r.db.ExecContext(
			ctx,
			`INSERT INTO tasks (id, type, payload, available_at)
			VALUES ($1, $2, $3, $4)`,
			t.ID,
			t.Type,
			payload,
			t.AvailableAt,
		)
	}

	if err != nil {
		return fmt.Errorf("create task: %w", err)
	}

	return nil
}

func (r *TaskRepository) GetByID(ctx context.Context, id string) (task.Task, error) {
	var t task.Task
	var payload []byte

	err := r.db.QueryRowContext(
		ctx,
		`SELECT id, type, payload, status, attempts, available_at, last_error, last_attempt_at, worker_id, lease_expires_at, fencing_token FROM tasks WHERE id = $1`,
		id,
	).Scan(
		&t.ID,
		&t.Type,
		&payload,
		&t.Status,
		&t.Attempts,
		&t.AvailableAt,
		&t.LastError,
		&t.LastAttemptAt,
		&t.WorkerID,
		&t.LeaseExpiresAt,
		&t.FencingToken,
	)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return task.Task{}, fmt.Errorf("task %q not found: %w", id, err)
		}

		return task.Task{}, fmt.Errorf("get task: %w", err)
	}

	t.Payload = json.RawMessage(payload)
	return t, nil
}

func (r *TaskRepository) ClaimNext(ctx context.Context, workerID string, leaseDuration time.Duration) (task.Task, bool, error) {
	if workerID == "" {
		return task.Task{}, false, errors.New("claim task: worker ID cannot be empty")
	}
	if leaseDuration <= 0 {
		leaseDuration = task.DefaultLeaseDuration
	}
	leaseSeconds := leaseDuration.Seconds()

	var t task.Task
	var payload []byte

	err := r.db.QueryRowContext(
		ctx,
		`
		WITH failed_exhausted AS (
			UPDATE tasks
			SET status = 'failed',
			    worker_id = NULL,
			    lease_expires_at = NULL,
			    last_error = COALESCE(last_error, 'max attempts exhausted: lease expired')
			WHERE id IN (
				SELECT id
				FROM tasks
				WHERE status = 'processing'
				  AND lease_expires_at <= NOW()
				  AND attempts >= $3
				FOR UPDATE SKIP LOCKED
			)
			RETURNING id
		),
		next_task AS (
			SELECT id
			FROM tasks
			WHERE (
				status IN ('pending', 'retry_wait')
				AND available_at <= NOW()
			) OR (
				status = 'processing'
				AND lease_expires_at <= NOW()
				AND attempts < $3
			)
			ORDER BY
				CASE WHEN status = 'processing' THEN lease_expires_at ELSE available_at END,
				created_at,
				id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE tasks
		SET status = 'processing',
		    attempts = attempts + 1,
		    last_attempt_at = NOW(),
		    worker_id = $1,
		    lease_expires_at = NOW() + make_interval(secs => $2),
		    fencing_token = fencing_token + 1
		WHERE id = (SELECT id FROM next_task)
		RETURNING id, type, payload, status, attempts, available_at, last_error, last_attempt_at, worker_id, lease_expires_at, fencing_token
		`,
		workerID,
		leaseSeconds,
		task.DefaultMaxAttempts,
	).Scan(
		&t.ID,
		&t.Type,
		&payload,
		&t.Status,
		&t.Attempts,
		&t.AvailableAt,
		&t.LastError,
		&t.LastAttemptAt,
		&t.WorkerID,
		&t.LeaseExpiresAt,
		&t.FencingToken,
	)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return task.Task{}, false, nil
		}
		return task.Task{}, false, fmt.Errorf("claim task: %w", err)
	}

	t.Payload = payload
	return t, true, nil
}

func (r *TaskRepository) RenewLease(ctx context.Context, id string, workerID string, fencingToken int64, leaseDuration time.Duration) error {
	if workerID == "" {
		return errors.New("renew lease: worker ID cannot be empty")
	}
	if leaseDuration <= 0 {
		leaseDuration = task.DefaultLeaseDuration
	}
	leaseSeconds := leaseDuration.Seconds()

	result, err := r.db.ExecContext(
		ctx,
		`
		UPDATE tasks
		SET lease_expires_at = NOW() + make_interval(secs => $4)
		WHERE id = $1
		  AND status = 'processing'
		  AND worker_id = $2
		  AND fencing_token = $3
		  AND lease_expires_at > NOW()
		`,
		id,
		workerID,
		fencingToken,
		leaseSeconds,
	)

	if err != nil {
		return fmt.Errorf("renew lease: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check renewed lease: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("renew lease for task %q: %w", id, task.ErrLeaseLost)
	}

	return nil
}

func (r *TaskRepository) Complete(ctx context.Context, id string, workerID string, fencingToken int64) error {
	result, err := r.db.ExecContext(
		ctx,
		`
		UPDATE tasks
		SET status = 'completed',
		    last_error = NULL,
		    worker_id = NULL,
		    lease_expires_at = NULL
		WHERE id = $1
		  AND status = 'processing'
		  AND worker_id = $2
		  AND fencing_token = $3
		`,
		id,
		workerID,
		fencingToken,
	)

	if err != nil {
		return fmt.Errorf("complete task: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check completed task: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf(
			"complete task %q: %w",
			id,
			task.ErrLeaseLost,
		)
	}

	return nil
}

func (r *TaskRepository) Fail(ctx context.Context, id string, workerID string, fencingToken int64, lastError ...string) error {
	var errMsg *string
	if len(lastError) > 0 && lastError[0] != "" {
		errMsg = &lastError[0]
	}

	result, err := r.db.ExecContext(
		ctx,
		`
		UPDATE tasks
		SET status = 'failed',
		    last_error = COALESCE($4, last_error),
		    worker_id = NULL,
		    lease_expires_at = NULL
		WHERE id = $1
		  AND status = 'processing'
		  AND worker_id = $2
		  AND fencing_token = $3
		`,
		id,
		workerID,
		fencingToken,
		errMsg,
	)

	if err != nil {
		return fmt.Errorf("fail task: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check failed task: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf(
			"fail task %q: %w",
			id,
			task.ErrLeaseLost,
		)
	}

	return nil
}

func (r *TaskRepository) ScheduleRetry(ctx context.Context, id string, workerID string, fencingToken int64, availableAt time.Time, lastError string) error {
	var errMsg *string
	if lastError != "" {
		errMsg = &lastError
	}

	result, err := r.db.ExecContext(
		ctx,
		`
		UPDATE tasks
		SET status = 'retry_wait',
		    available_at = $4,
		    last_error = $5,
		    worker_id = NULL,
		    lease_expires_at = NULL
		WHERE id = $1
		  AND status = 'processing'
		  AND worker_id = $2
		  AND fencing_token = $3
		`,
		id,
		workerID,
		fencingToken,
		availableAt,
		errMsg,
	)

	if err != nil {
		return fmt.Errorf("schedule retry task: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check schedule retry task: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf(
			"schedule retry task %q: %w",
			id,
			task.ErrLeaseLost,
		)
	}

	return nil
}

func (r *TaskRepository) Retry(ctx context.Context, id string, workerID string, fencingToken int64, availableAt time.Time, lastError string) error {
	return r.ScheduleRetry(ctx, id, workerID, fencingToken, availableAt, lastError)
}
