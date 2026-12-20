package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/storage"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type Metrics interface {
	TaskFailed(taskType string)
	WorkerLeaseRecovered()
}

type dbOperationMetrics interface {
	ObserveDBOperationDuration(operation string, duration time.Duration)
}

type dbOperationPhaseMetrics interface {
	ObserveDBOperationPhaseDuration(operation, phase string, duration time.Duration)
}

const (
	opCreateOrGet = "create_or_get"
	opClaimNext   = "claim_next"
	opComplete    = "complete"
	opRenewLease  = "renew_lease"

	phaseConnAcquire = "conn_acquire"
	phaseQueryExec   = "query_exec"
	phaseTotal       = "total"
)

// QueueStats is an alias for storage.QueueStats.
type QueueStats = storage.QueueStats

var _ storage.TaskRepository = (*TaskRepository)(nil)

const defaultDLQLimit = 50

type TaskRepository struct {
	db              *sql.DB
	metrics         Metrics
	logger          *slog.Logger
	defaultDLQLimit int
	maxAttempts     int
}

func NewTaskRepository(db *sql.DB) *TaskRepository {
	return &TaskRepository{
		db:              db,
		defaultDLQLimit: defaultDLQLimit,
		maxAttempts:     task.DefaultMaxAttempts,
	}
}

func (r *TaskRepository) WithMetrics(m Metrics) *TaskRepository {
	r.metrics = m
	return r
}

func (r *TaskRepository) WithLogger(l *slog.Logger) *TaskRepository {
	r.logger = l
	return r
}

// WithDefaultDLQLimit sets the fallback page limit used by ListFailed when limit <= 0.
func (r *TaskRepository) WithDefaultDLQLimit(limit int) *TaskRepository {
	if limit > 0 {
		r.defaultDLQLimit = limit
	}
	return r
}

// WithMaxAttempts sets the maximum attempts threshold used when reclaiming expired leases.
func (r *TaskRepository) WithMaxAttempts(maxAttempts int) *TaskRepository {
	if maxAttempts > 0 {
		r.maxAttempts = maxAttempts
	}
	return r
}

func (r *TaskRepository) effectiveDefaultDLQLimit() int {
	if r.defaultDLQLimit > 0 {
		return r.defaultDLQLimit
	}
	return defaultDLQLimit
}

func (r *TaskRepository) effectiveMaxAttempts() int {
	if r.maxAttempts > 0 {
		return r.maxAttempts
	}
	return task.DefaultMaxAttempts
}

func (r *TaskRepository) log() *slog.Logger {
	if r.logger != nil {
		return r.logger
	}
	return slog.Default()
}

func (r *TaskRepository) observeOpPhase(operation, phase string, d time.Duration) {
	if obs, ok := r.metrics.(dbOperationPhaseMetrics); ok {
		obs.ObserveDBOperationPhaseDuration(operation, phase, d)
		return
	}
	if phase == phaseTotal {
		if obs, ok := r.metrics.(dbOperationMetrics); ok {
			obs.ObserveDBOperationDuration(operation, d)
		}
	}
}

func (r *TaskRepository) runWithConn(ctx context.Context, operation string, fn func(conn *sql.Conn) error) error {
	opStart := time.Now()

	acquireStart := time.Now()
	conn, err := r.db.Conn(ctx)
	r.observeOpPhase(operation, phaseConnAcquire, time.Since(acquireStart))
	if err != nil {
		r.observeOpPhase(operation, phaseTotal, time.Since(opStart))
		return err
	}

	closed := false
	defer func() {
		if !closed {
			_ = conn.Close()
		}
	}()

	queryStart := time.Now()
	fnErr := fn(conn)
	r.observeOpPhase(operation, phaseQueryExec, time.Since(queryStart))

	_ = conn.Close()
	closed = true
	r.observeOpPhase(operation, phaseTotal, time.Since(opStart))
	return fnErr
}

func nullableString(s string) sql.NullString {
	if s == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: s, Valid: true}
}

const taskColumns = `id, type, payload, status, attempts, available_at, last_error, last_attempt_at, worker_id, lease_expires_at, fencing_token, idempotency_key, created_at, completed_at`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanTask(scanner rowScanner, extraDest ...any) (task.Task, error) {
	var t task.Task
	var payload []byte
	var idempotencyKey sql.NullString

	dest := []any{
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
		&idempotencyKey,
		&t.CreatedAt,
		&t.CompletedAt,
	}
	dest = append(dest, extraDest...)

	if err := scanner.Scan(dest...); err != nil {
		return task.Task{}, err
	}

	t.Payload = json.RawMessage(payload)
	t.IdempotencyKey = idempotencyKey.String
	return t, nil
}

func (r *TaskRepository) Create(ctx context.Context, t task.Task) error {
	payload := t.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	key := nullableString(t.IdempotencyKey)

	var err error
	if t.AvailableAt.IsZero() {
		_, err = r.db.ExecContext(
			ctx,
			`INSERT INTO tasks (id, type, payload, idempotency_key)
			VALUES ($1, $2, $3, $4)`,
			t.ID,
			t.Type,
			string(payload),
			key,
		)
	} else {
		_, err = r.db.ExecContext(
			ctx,
			`INSERT INTO tasks (id, type, payload, idempotency_key, available_at)
			VALUES ($1, $2, $3, $4, $5)`,
			t.ID,
			t.Type,
			string(payload),
			key,
			t.AvailableAt,
		)
	}

	if err != nil {
		return fmt.Errorf("create task: %w", err)
	}

	return nil
}

func (r *TaskRepository) CreateOrGet(ctx context.Context, t task.Task) (task.Task, bool, error) {
	payload := t.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	key := nullableString(t.IdempotencyKey)

	var insertQuery string
	var args []any
	if t.AvailableAt.IsZero() {
		insertQuery = `
			INSERT INTO tasks (id, type, payload, idempotency_key)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (idempotency_key) DO NOTHING
			RETURNING ` + taskColumns
		args = []any{t.ID, t.Type, string(payload), key}
	} else {
		insertQuery = `
			INSERT INTO tasks (id, type, payload, idempotency_key, available_at)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (idempotency_key) DO NOTHING
			RETURNING ` + taskColumns
		args = []any{t.ID, t.Type, string(payload), key, t.AvailableAt}
	}

	var resultTask task.Task
	var created bool
	err := r.runWithConn(ctx, opCreateOrGet, func(conn *sql.Conn) error {
		createdTask, err := scanTask(conn.QueryRowContext(ctx, insertQuery, args...))
		if err == nil {
			resultTask = createdTask
			created = true
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) || !key.Valid {
			return fmt.Errorf("create task: %w", err)
		}

		var payloadMatches bool
		existing, err := scanTask(
			conn.QueryRowContext(
				ctx,
				`SELECT `+taskColumns+`, (type = $2 AND payload = $3::jsonb) AS payload_matches
				FROM tasks
				WHERE idempotency_key = $1`,
				t.IdempotencyKey,
				t.Type,
				string(payload),
			),
			&payloadMatches,
		)
		if err != nil {
			return fmt.Errorf("get existing idempotent task: %w", err)
		}

		if !payloadMatches {
			return task.ErrIdempotencyConflict
		}

		resultTask = existing
		created = false
		return nil
	})
	if err != nil {
		return task.Task{}, false, err
	}

	return resultTask, created, nil
}

func (r *TaskRepository) GetByID(ctx context.Context, id string) (task.Task, error) {
	t, err := scanTask(
		r.db.QueryRowContext(
			ctx,
			`SELECT `+taskColumns+` FROM tasks WHERE id = $1`,
			id,
		),
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return task.Task{}, fmt.Errorf("task %q not found: %w", id, task.ErrTaskNotFound)
		}

		return task.Task{}, fmt.Errorf("get task: %w", err)
	}

	return t, nil
}

func (r *TaskRepository) ListFailed(ctx context.Context, limit, offset int) ([]task.Task, error) {
	if limit <= 0 {
		limit = r.effectiveDefaultDLQLimit()
	}
	if offset < 0 {
		offset = 0
	}

	rows, err := r.db.QueryContext(
		ctx,
		`SELECT `+taskColumns+`
		FROM tasks
		WHERE status = $1
		ORDER BY last_attempt_at DESC NULLS LAST, created_at DESC, id DESC
		LIMIT $2 OFFSET $3`,
		task.StatusFailed,
		limit,
		offset,
	)
	if err != nil {
		return nil, fmt.Errorf("list failed tasks: %w", err)
	}
	defer rows.Close()

	tasks := make([]task.Task, 0)
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, fmt.Errorf("scan failed task: %w", err)
		}
		tasks = append(tasks, t)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate failed tasks: %w", err)
	}

	return tasks, nil
}

func (r *TaskRepository) GetFailedByID(ctx context.Context, id string) (task.Task, error) {
	t, err := scanTask(
		r.db.QueryRowContext(
			ctx,
			`SELECT `+taskColumns+` FROM tasks WHERE id = $1 AND status = $2`,
			id,
			task.StatusFailed,
		),
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return task.Task{}, fmt.Errorf("failed task %q not found: %w", id, task.ErrTaskNotFound)
		}

		return task.Task{}, fmt.Errorf("get failed task: %w", err)
	}

	return t, nil
}

func (r *TaskRepository) RetryFailed(ctx context.Context, id string) (task.Task, error) {
	t, err := scanTask(
		r.db.QueryRowContext(
			ctx,
			`UPDATE tasks
			SET status = $2,
			    attempts = 0,
			    available_at = NOW(),
			    worker_id = NULL,
			    lease_expires_at = NULL,
			    completed_at = NULL
			WHERE id = $1
			  AND status = $3
			RETURNING `+taskColumns,
			id,
			task.StatusPending,
			task.StatusFailed,
		),
	)
	if err == nil {
		return t, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return task.Task{}, fmt.Errorf("retry failed task: %w", err)
	}

	existing, getErr := r.GetByID(ctx, id)
	if getErr != nil {
		return task.Task{}, getErr
	}

	return task.Task{}, fmt.Errorf(
		"retry failed task %q (status=%s): %w",
		existing.ID,
		existing.Status,
		task.ErrTaskNotFailed,
	)
}

func (r *TaskRepository) ClaimNext(ctx context.Context, workerID string, leaseDuration time.Duration) (task.Task, bool, error) {
	if workerID == "" {
		return task.Task{}, false, errors.New("claim task: worker ID cannot be empty")
	}
	if leaseDuration <= 0 {
		leaseDuration = task.DefaultLeaseDuration
	}
	leaseSeconds := leaseDuration.Seconds()

	var claimed task.Task
	var hasClaimed bool
	var leaseRecovered bool
	var exhaustedTasks []task.Task

	err := r.runWithConn(ctx, opClaimNext, func(conn *sql.Conn) error {
		var queryErr error
		claimed, hasClaimed, leaseRecovered, exhaustedTasks, queryErr = r.claimNextQuery(ctx, conn, workerID, leaseSeconds)
		return queryErr
	})
	if err != nil {
		return task.Task{}, false, err
	}

	for _, et := range exhaustedTasks {
		if r.metrics != nil {
			r.metrics.TaskFailed(et.Type)
		}
		lastErr := "max attempts exhausted: lease expired"
		if et.LastError != nil && *et.LastError != "" {
			lastErr = *et.LastError
		}
		r.log().Error("Task permanently failed",
			slog.String(logging.FieldTaskID, et.ID),
			slog.String(logging.FieldTaskType, et.Type),
			slog.Int(logging.FieldAttempt, et.Attempts),
			slog.String(logging.FieldError, lastErr),
		)
	}

	if hasClaimed && leaseRecovered {
		if r.metrics != nil {
			r.metrics.WorkerLeaseRecovered()
		}
		r.log().Warn("Lease recovered",
			slog.String(logging.FieldTaskID, claimed.ID),
			slog.String(logging.FieldTaskType, claimed.Type),
			slog.String(logging.FieldWorkerID, workerID),
			slog.Int(logging.FieldAttempt, claimed.Attempts),
		)
	}

	if !hasClaimed {
		return task.Task{}, false, nil
	}

	return claimed, true, nil
}

func (r *TaskRepository) claimNextQuery(ctx context.Context, conn *sql.Conn, workerID string, leaseSeconds float64) (task.Task, bool, bool, []task.Task, error) {
	rows, err := conn.QueryContext(
		ctx,
		`
		WITH failed_exhausted AS (
			UPDATE tasks
			SET status = 'failed',
			    worker_id = NULL,
			    lease_expires_at = NULL,
			    completed_at = NOW(),
			    last_error = COALESCE(last_error, 'max attempts exhausted: lease expired')
			WHERE id IN (
				SELECT id
				FROM tasks
				WHERE status = 'processing'
				  AND lease_expires_at <= NOW()
				  AND attempts >= $3
				FOR UPDATE SKIP LOCKED
			)
			RETURNING id, type, attempts, last_error, created_at, completed_at
		),
		next_task AS (
			SELECT id, status AS prev_status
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
		),
		claimed AS (
			UPDATE tasks
			SET status = 'processing',
			    attempts = attempts + 1,
			    last_attempt_at = NOW(),
			    worker_id = $1,
			    lease_expires_at = NOW() + make_interval(secs => $2),
			    fencing_token = fencing_token + 1
			FROM next_task
			WHERE tasks.id = next_task.id
			RETURNING
				tasks.id,
				tasks.type,
				tasks.payload,
				tasks.status,
				tasks.attempts,
				tasks.available_at,
				tasks.last_error,
				tasks.last_attempt_at,
				tasks.worker_id,
				tasks.lease_expires_at,
				tasks.fencing_token,
				tasks.idempotency_key,
				tasks.created_at,
				tasks.completed_at,
				(next_task.prev_status = 'processing') AS lease_recovered
		)
		SELECT
			id, type, payload, status, attempts, available_at, last_error,
			last_attempt_at, worker_id, lease_expires_at, fencing_token,
			idempotency_key, created_at, completed_at,
			false AS is_exhausted_fail,
			lease_recovered
		FROM claimed
		UNION ALL
		SELECT
			id, type, '{}'::jsonb AS payload, ''::text AS status, attempts,
			NOW() AS available_at, last_error, NULL::timestamptz AS last_attempt_at,
			NULL::text AS worker_id, NULL::timestamptz AS lease_expires_at, 0::bigint AS fencing_token,
			NULL::text AS idempotency_key, created_at, completed_at,
			true AS is_exhausted_fail,
			false AS lease_recovered
		FROM failed_exhausted
		`,
		workerID,
		leaseSeconds,
		r.effectiveMaxAttempts(),
	)
	if err != nil {
		return task.Task{}, false, false, nil, fmt.Errorf("claim task: %w", err)
	}
	defer rows.Close()

	var claimed task.Task
	var hasClaimed bool
	var leaseRecovered bool
	var exhaustedTasks []task.Task

	for rows.Next() {
		var isExhaustedFail bool
		var rowLeaseRecovered bool
		rowTask, err := scanTask(rows, &isExhaustedFail, &rowLeaseRecovered)
		if err != nil {
			return task.Task{}, false, false, nil, fmt.Errorf("scan claimed task: %w", err)
		}
		if isExhaustedFail {
			exhaustedTasks = append(exhaustedTasks, rowTask)
			continue
		}
		claimed = rowTask
		hasClaimed = true
		leaseRecovered = rowLeaseRecovered
	}

	if err := rows.Err(); err != nil {
		return task.Task{}, false, false, nil, fmt.Errorf("iterate claimed tasks: %w", err)
	}

	return claimed, hasClaimed, leaseRecovered, exhaustedTasks, nil
}

func (r *TaskRepository) RenewLease(ctx context.Context, id string, workerID string, fencingToken int64, leaseDuration time.Duration) error {
	if workerID == "" {
		return errors.New("renew lease: worker ID cannot be empty")
	}
	if leaseDuration <= 0 {
		leaseDuration = task.DefaultLeaseDuration
	}
	leaseSeconds := leaseDuration.Seconds()

	return r.runWithConn(ctx, opRenewLease, func(conn *sql.Conn) error {
		result, err := conn.ExecContext(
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
	})
}

func (r *TaskRepository) Complete(ctx context.Context, id string, workerID string, fencingToken int64) error {
	return r.runWithConn(ctx, opComplete, func(conn *sql.Conn) error {
		result, err := conn.ExecContext(
			ctx,
			`
			UPDATE tasks
			SET status = 'completed',
			    last_error = NULL,
			    worker_id = NULL,
			    lease_expires_at = NULL,
			    completed_at = NOW()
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
	})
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
		    lease_expires_at = NULL,
		    completed_at = NOW()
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

func (r *TaskRepository) RecordEmailDelivery(ctx context.Context, taskID, idempotencyKey string, payload json.RawMessage) (bool, error) {
	if taskID == "" {
		return false, errors.New("record email delivery: task ID cannot be empty")
	}
	if idempotencyKey == "" {
		return false, errors.New("record email delivery: idempotency key cannot be empty")
	}
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}

	result, err := r.db.ExecContext(
		ctx,
		`INSERT INTO email_deliveries (task_id, idempotency_key, payload)
		VALUES ($1, $2, $3)
		ON CONFLICT (idempotency_key) DO NOTHING`,
		taskID,
		idempotencyKey,
		string(payload),
	)
	if err != nil {
		return false, fmt.Errorf("record email delivery: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("check email delivery insert: %w", err)
	}

	return rowsAffected == 1, nil
}

func (r *TaskRepository) GetQueueStats(ctx context.Context) (QueueStats, error) {
	var stats QueueStats
	err := r.db.QueryRowContext(
		ctx,
		`SELECT
			COUNT(*) FILTER (WHERE status = 'pending' AND available_at <= NOW()) AS pending_count,
			COUNT(*) FILTER (WHERE status = 'processing') AS processing_count,
			COUNT(*) FILTER (WHERE status = 'retry_wait') AS retry_wait_count,
			GREATEST(
				0,
				COALESCE(
					EXTRACT(EPOCH FROM (NOW() - MIN(created_at) FILTER (WHERE status = 'pending' AND available_at <= NOW()))),
					0
				)
			)::double precision AS oldest_pending_age_seconds
		FROM tasks`,
	).Scan(
		&stats.Pending,
		&stats.Processing,
		&stats.RetryWait,
		&stats.OldestPendingAgeSeconds,
	)
	if err != nil {
		return QueueStats{}, fmt.Errorf("get queue stats: %w", err)
	}

	return stats, nil
}
