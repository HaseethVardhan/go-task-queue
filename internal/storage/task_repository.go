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
		`SELECT id, type, payload, status, attempts, available_at, last_error, last_attempt_at FROM tasks WHERE id = $1`,
		id,
	).Scan(&t.ID, &t.Type, &payload, &t.Status, &t.Attempts, &t.AvailableAt, &t.LastError, &t.LastAttemptAt)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return task.Task{}, fmt.Errorf("task %q not found: %w", id, err)
		}

		return task.Task{}, fmt.Errorf("get task: %w", err)
	}

	t.Payload = json.RawMessage(payload)
	return t, nil
}

func (r *TaskRepository) ClaimNext(ctx context.Context) (task.Task, bool, error) {
	var t task.Task
	var payload []byte

	err := r.db.QueryRowContext(
		ctx,
		`
		UPDATE tasks
		SET status = 'processing',
		    attempts = attempts + 1,
		    last_attempt_at = NOW()
		WHERE id = (
			SELECT id
			FROM tasks
			WHERE status IN ('pending', 'retry_wait')
			  AND available_at <= NOW()
			ORDER BY available_at, created_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		RETURNING id, type, payload, status, attempts, available_at, last_error, last_attempt_at
		`,
	).Scan(&t.ID, &t.Type, &payload, &t.Status, &t.Attempts, &t.AvailableAt, &t.LastError, &t.LastAttemptAt)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return task.Task{}, false, nil
		}
		return task.Task{}, false, fmt.Errorf("claim task: %w", err)
	}

	t.Payload = payload
	return t, true, nil
}

func (r *TaskRepository) Complete(ctx context.Context, id string) error {
	result, err := r.db.ExecContext(
		ctx,
		`
		UPDATE tasks
		SET status = 'completed',
		    last_error = NULL
		WHERE id = $1 AND status = 'processing'
		`,
		id,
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
			"complete task %q: task not found or not processing",
			id,
		)
	}

	return nil
}

func (r *TaskRepository) Fail(ctx context.Context, id string, lastError ...string) error {
	var errMsg *string
	if len(lastError) > 0 && lastError[0] != "" {
		errMsg = &lastError[0]
	}

	result, err := r.db.ExecContext(
		ctx,
		`
		UPDATE tasks
		SET status = 'failed',
		    last_error = COALESCE($2, last_error)
		WHERE id = $1 AND status = 'processing'
		`,
		id,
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
			"fail task %q: task not found or not processing",
			id,
		)
	}

	return nil
}

func (r *TaskRepository) ScheduleRetry(ctx context.Context, id string, availableAt time.Time, lastError string) error {
	var errMsg *string
	if lastError != "" {
		errMsg = &lastError
	}

	result, err := r.db.ExecContext(
		ctx,
		`
		UPDATE tasks
		SET status = 'retry_wait',
		    available_at = $2,
		    last_error = $3
		WHERE id = $1 AND status = 'processing'
		`,
		id,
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
			"schedule retry task %q: task not found or not processing",
			id,
		)
	}

	return nil
}

func (r *TaskRepository) Retry(ctx context.Context, id string, availableAt time.Time, lastError string) error {
	return r.ScheduleRetry(ctx, id, availableAt, lastError)
}
