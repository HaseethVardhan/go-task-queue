package postgres_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

const testDBAdvisoryLockID int64 = 742819305

func TestMain(m *testing.M) {
	flag.Parse()
	if !testing.Short() {
		if connString := os.Getenv("DATABASE_URL"); connString != "" {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			db, err := postgres.Open(ctx, connString)
			if err != nil {
				cancel()
				fmt.Fprintf(os.Stderr, "connect test lock db: %v\n", err)
				os.Exit(1)
			}
			lockConn, err := db.Conn(ctx)
			if err != nil {
				cancel()
				_ = db.Close()
				fmt.Fprintf(os.Stderr, "acquire test lock conn: %v\n", err)
				os.Exit(1)
			}
			if _, err := lockConn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, testDBAdvisoryLockID); err != nil {
				cancel()
				_ = lockConn.Close()
				_ = db.Close()
				fmt.Fprintf(os.Stderr, "acquire test db advisory lock: %v\n", err)
				os.Exit(1)
			}
			cancel()

			code := m.Run()

			unlockCtx, unlockCancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = lockConn.ExecContext(unlockCtx, `SELECT pg_advisory_unlock($1)`, testDBAdvisoryLockID)
			unlockCancel()
			_ = lockConn.Close()
			_ = db.Close()
			os.Exit(code)
		}
	}
	os.Exit(m.Run())
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping postgres integration test in short mode")
	}

	connString := os.Getenv("DATABASE_URL")
	if connString == "" {
		t.Fatal("DATABASE_URL environment variable is required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	db, err := postgres.Open(ctx, connString)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})

	return db
}

func insertTestTask(
	t *testing.T,
	db *sql.DB,
	id string,
	status string,
) {
	t.Helper()

	_, err := db.ExecContext(
		context.Background(),
		`INSERT INTO tasks (id, type, payload, status)
		 VALUES ($1, $2, $3, $4)`,
		id,
		"demo",
		[]byte(`{"message":"test"}`),
		status,
	)
	if err != nil {
		t.Fatalf("insert test task: %v", err)
	}

	t.Cleanup(func() {
		_, err := db.ExecContext(
			context.Background(),
			`DELETE FROM tasks WHERE id = $1`,
			id,
		)
		if err != nil {
			t.Errorf("clean up test task %q: %v", id, err)
		}
	})
}

func insertProcessingTask(
	t *testing.T,
	db *sql.DB,
	id string,
	workerID string,
	fencingToken int64,
	attempts int,
	leaseExpiresAt time.Time,
) {
	t.Helper()

	_, err := db.ExecContext(
		context.Background(),
		`INSERT INTO tasks (id, type, payload, status, worker_id, fencing_token, attempts, lease_expires_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		id,
		"demo",
		[]byte(`{"message":"test"}`),
		task.StatusProcessing,
		workerID,
		fencingToken,
		attempts,
		leaseExpiresAt,
	)
	if err != nil {
		t.Fatalf("insert processing test task: %v", err)
	}

	t.Cleanup(func() {
		_, err := db.ExecContext(
			context.Background(),
			`DELETE FROM tasks WHERE id = $1`,
			id,
		)
		if err != nil {
			t.Errorf("clean up test task %q: %v", id, err)
		}
	})
}

func countEmailDeliveriesByKey(t *testing.T, db *sql.DB, key string) int {
	t.Helper()

	var count int
	if err := db.QueryRowContext(
		context.Background(),
		`SELECT COUNT(*) FROM email_deliveries WHERE idempotency_key = $1`,
		key,
	).Scan(&count); err != nil {
		t.Fatalf("count email_deliveries for key %q: %v", key, err)
	}
	return count
}

func TestTaskRepository_CreateAndGetByID(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	want := task.Task{
		ID:      "test-create-get-001",
		Type:    "demo",
		Payload: []byte(`{"message":"hello"}`),
	}

	t.Cleanup(func() {
		_, _ = db.ExecContext(ctx, `DELETE FROM tasks WHERE id = $1`, want.ID)
	})

	if err := repo.Create(ctx, want); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	got, err := repo.GetByID(ctx, want.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}

	if got.ID != want.ID {
		t.Errorf("ID = %q, want %q", got.ID, want.ID)
	}
	if got.Type != want.Type {
		t.Errorf("Type = %q, want %q", got.Type, want.Type)
	}
	var gotJSON, wantJSON any

	if err := json.Unmarshal(got.Payload, &gotJSON); err != nil {
		t.Fatalf("unmarshal retrieved payload: %v", err)
	}

	if err := json.Unmarshal(want.Payload, &wantJSON); err != nil {
		t.Fatalf("unmarshal expected payload: %v", err)
	}

	if !reflect.DeepEqual(gotJSON, wantJSON) {
		t.Errorf("Payload = %s, want %s", got.Payload, want.Payload)
	}
}

func TestTaskRepository_GetByID_Status(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)

	ctx := context.Background()
	id := "test-status-retrieval"

	insertTestTask(t, db, id, "processing")

	got, err := repo.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}

	if got.ID != id {
		t.Errorf("ID = %q, want %q", got.ID, id)
	}

	if got.Status != "processing" {
		t.Errorf("Status = %q, want %q", got.Status, "processing")
	}
}

func TestTaskRepository_GetByID_NotFound(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)

	_, err := repo.GetByID(context.Background(), "nonexistent-task")
	if !errors.Is(err, task.ErrTaskNotFound) {
		t.Fatalf("GetByID() error = %v, want %v", err, task.ErrTaskNotFound)
	}
}

func TestTaskRepository_ClaimNext(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	insertTestTask(t, db, "claim-test-001", "pending")

	got, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if !ok {
		t.Fatal("ClaimNext() returned no task, want one")
	}
	if got.ID != "claim-test-001" {
		t.Fatalf("claimed ID = %q, want %q", got.ID, "claim-test-001")
	}
	if got.WorkerID == nil || *got.WorkerID != "worker-1" {
		t.Errorf("WorkerID = %v, want 'worker-1'", got.WorkerID)
	}
	if got.FencingToken != 1 {
		t.Errorf("FencingToken = %d, want 1", got.FencingToken)
	}
	if got.LeaseExpiresAt == nil || !got.LeaseExpiresAt.After(time.Now()) {
		t.Errorf("LeaseExpiresAt = %v, want future timestamp", got.LeaseExpiresAt)
	}

	var status string
	if err := db.QueryRowContext(
		ctx,
		`SELECT status FROM tasks WHERE id = $1`,
		got.ID,
	).Scan(&status); err != nil {
		t.Fatalf("query claimed task status: %v", err)
	}

	if status != "processing" {
		t.Errorf("status = %q, want %q", status, "processing")
	}
}

func TestTaskRepository_ClaimNext_NoPendingTasks(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	// This test requires a clean database with no pending tasks.
	var count int
	err := db.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM tasks WHERE status = 'pending'`,
	).Scan(&count)
	if err != nil {
		t.Fatalf("count pending tasks: %v", err)
	}
	if count != 0 {
		t.Fatalf(
			"database has %d pending tasks; clean the database before running this test",
			count,
		)
	}

	_, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if ok {
		t.Fatal("ClaimNext() returned a task; want no task")
	}
}

func TestTaskRepository_Complete(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	insertProcessingTask(t, db, "complete-test-001", "worker-1", 1, 1, time.Now().Add(30*time.Second))

	if err := repo.Complete(ctx, "complete-test-001", "worker-1", 1); err != nil {
		t.Fatalf("Complete() error = %v", err)
	}

	got, err := repo.GetByID(ctx, "complete-test-001")
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}

	if got.Status != "completed" {
		t.Errorf("status = %q, want %q", got.Status, "completed")
	}
	if got.WorkerID != nil {
		t.Errorf("WorkerID = %v, want nil", got.WorkerID)
	}
	if got.LeaseExpiresAt != nil {
		t.Errorf("LeaseExpiresAt = %v, want nil", got.LeaseExpiresAt)
	}
}

func TestTaskRepository_Complete_InvalidStatus(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)

	insertTestTask(t, db, "complete-pending-001", "pending")

	err := repo.Complete(context.Background(), "complete-pending-001", "worker-1", 1)
	if err == nil {
		t.Fatal("Complete() expected an error for a pending task")
	}
}

func TestTaskRepository_Complete_NotFound(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)

	err := repo.Complete(context.Background(), "complete-missing-001", "worker-1", 1)
	if err == nil {
		t.Fatal("Complete() expected an error for a missing task")
	}
}

func TestTaskRepository_Fail(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	insertProcessingTask(t, db, "fail-test-001", "worker-1", 1, 1, time.Now().Add(30*time.Second))

	if err := repo.Fail(ctx, "fail-test-001", "worker-1", 1); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}

	got, err := repo.GetByID(ctx, "fail-test-001")
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}

	if got.Status != "failed" {
		t.Errorf("status = %q, want %q", got.Status, "failed")
	}
	if got.WorkerID != nil {
		t.Errorf("WorkerID = %v, want nil", got.WorkerID)
	}
	if got.LeaseExpiresAt != nil {
		t.Errorf("LeaseExpiresAt = %v, want nil", got.LeaseExpiresAt)
	}
}

func TestTaskRepository_Fail_InvalidStatus(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)

	insertTestTask(t, db, "fail-pending-001", "pending")

	err := repo.Fail(context.Background(), "fail-pending-001", "worker-1", 1)
	if err == nil {
		t.Fatal("Fail() expected an error for a pending task")
	}
}

func TestTaskRepository_Fail_NotFound(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)

	err := repo.Fail(context.Background(), "fail-missing-001", "worker-1", 1)
	if err == nil {
		t.Fatal("Fail() expected an error for a missing task")
	}
}

func TestTaskRepository_ClaimNext_DatabaseError(t *testing.T) {
	// This checks a repository error without requiring a live database.
	// A nil receiver is not a valid way to test database errors, so this
	// test is intentionally omitted until we introduce an injectable DB layer.
	t.Skip("requires an injectable database layer")
}

func TestTaskRepository_SuccessfulRetryFlow(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	id := "test-retry-success-001"
	insertTestTask(t, db, id, "pending")

	// 1. Initial claim: status -> processing, attempts = 1
	claimed, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if !ok || claimed.ID != id {
		t.Fatalf("expected to claim task %q, got ok=%v, id=%q", id, ok, claimed.ID)
	}
	if claimed.Attempts != 1 {
		t.Errorf("claimed Attempts = %d, want 1", claimed.Attempts)
	}
	if claimed.FencingToken != 1 {
		t.Errorf("claimed FencingToken = %d, want 1", claimed.FencingToken)
	}
	if claimed.LastAttemptAt == nil {
		t.Error("claimed LastAttemptAt is nil, want non-nil")
	}

	// 2. Retryable failure: schedule retry for available_at in the past so it's immediately claimable
	retryErr := "temporary network timeout"
	pastAvailableAt := time.Now().Add(-100 * time.Millisecond)
	if err := repo.ScheduleRetry(ctx, id, "worker-1", claimed.FencingToken, pastAvailableAt, retryErr); err != nil {
		t.Fatalf("ScheduleRetry() error = %v", err)
	}

	retriedTask, err := repo.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if retriedTask.Status != task.StatusRetryWait {
		t.Errorf("Status = %q, want %q", retriedTask.Status, task.StatusRetryWait)
	}
	if retriedTask.LastError == nil || *retriedTask.LastError != retryErr {
		t.Errorf("LastError = %v, want %q", retriedTask.LastError, retryErr)
	}
	if retriedTask.Attempts != 1 {
		t.Errorf("Attempts = %d, want 1", retriedTask.Attempts)
	}
	if retriedTask.WorkerID != nil || retriedTask.LeaseExpiresAt != nil {
		t.Errorf("expected WorkerID and LeaseExpiresAt cleared on retry_wait, got %v / %v", retriedTask.WorkerID, retriedTask.LeaseExpiresAt)
	}

	// 3. Second claim: status -> processing, attempts = 2
	claimed2, ok, err := repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext() 2nd time error = %v", err)
	}
	if !ok || claimed2.ID != id {
		t.Fatalf("expected to claim task %q on retry, got ok=%v, id=%q", id, ok, claimed2.ID)
	}
	if claimed2.Attempts != 2 {
		t.Errorf("claimed Attempts = %d, want 2", claimed2.Attempts)
	}
	if claimed2.FencingToken != 2 {
		t.Errorf("claimed FencingToken = %d, want 2", claimed2.FencingToken)
	}

	// 4. Successful execution: complete task
	if err := repo.Complete(ctx, id, "worker-2", claimed2.FencingToken); err != nil {
		t.Fatalf("Complete() error = %v", err)
	}

	completedTask, err := repo.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if completedTask.Status != task.StatusCompleted {
		t.Errorf("Status = %q, want %q", completedTask.Status, task.StatusCompleted)
	}
	if completedTask.Attempts != 2 {
		t.Errorf("Attempts = %d, want 2", completedTask.Attempts)
	}
	if completedTask.LastError != nil {
		t.Errorf("LastError after completion = %v, want nil", completedTask.LastError)
	}
	if completedTask.FencingToken != 2 {
		t.Errorf("FencingToken after completion = %d, want 2", completedTask.FencingToken)
	}
}

func TestTaskRepository_ExhaustedAttempts(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	id := "test-exhausted-001"
	insertTestTask(t, db, id, "pending")

	maxAttempts := 5

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		claimed, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
		if err != nil {
			t.Fatalf("attempt %d: ClaimNext() error = %v", attempt, err)
		}
		if !ok || claimed.ID != id {
			t.Fatalf("attempt %d: expected to claim task %q, got ok=%v, id=%q", attempt, id, ok, claimed.ID)
		}
		if claimed.Attempts != attempt {
			t.Fatalf("attempt %d: Attempts = %d, want %d", attempt, claimed.Attempts, attempt)
		}

		if attempt < maxAttempts {
			// Schedule retry
			if err := repo.ScheduleRetry(ctx, id, "worker-1", claimed.FencingToken, time.Now().Add(-10*time.Millisecond), fmt.Sprintf("failure on attempt %d", attempt)); err != nil {
				t.Fatalf("attempt %d: ScheduleRetry() error = %v", attempt, err)
			}
		} else {
			// Max attempts exhausted: mark failed
			if err := repo.Fail(ctx, id, "worker-1", claimed.FencingToken, "max attempts exhausted"); err != nil {
				t.Fatalf("Fail() error = %v", err)
			}
		}
	}

	failedTask, err := repo.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if failedTask.Status != task.StatusFailed {
		t.Errorf("Status = %q, want %q", failedTask.Status, task.StatusFailed)
	}
	if failedTask.Attempts != maxAttempts {
		t.Errorf("Attempts = %d, want %d", failedTask.Attempts, maxAttempts)
	}
	if failedTask.LastError == nil || *failedTask.LastError != "max attempts exhausted" {
		t.Errorf("LastError = %v, want 'max attempts exhausted'", failedTask.LastError)
	}

	// Should not be claimed again
	_, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if ok {
		t.Fatal("ClaimNext() claimed a failed task; want none")
	}
}

func TestTaskRepository_PermanentFailure(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	id := "test-perm-fail-001"
	insertTestTask(t, db, id, "pending")

	claimed, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if !ok || claimed.ID != id {
		t.Fatalf("expected to claim %q, got ok=%v", id, ok)
	}

	permErr := "permanent failure: invalid json syntax"
	if err := repo.Fail(ctx, id, "worker-1", claimed.FencingToken, permErr); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}

	failedTask, err := repo.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if failedTask.Status != task.StatusFailed {
		t.Errorf("Status = %q, want %q", failedTask.Status, task.StatusFailed)
	}
	if failedTask.Attempts != 1 {
		t.Errorf("Attempts = %d, want 1", failedTask.Attempts)
	}
	if failedTask.LastError == nil || *failedTask.LastError != permErr {
		t.Errorf("LastError = %v, want %q", failedTask.LastError, permErr)
	}

	// Verify not claimed again
	_, ok, err = repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if ok {
		t.Fatal("ClaimNext() claimed task; want none")
	}
}

func TestTaskRepository_DelayedRetries(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	id := "test-delayed-retry-001"
	insertTestTask(t, db, id, "pending")

	// Claim it
	claimed, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
	if err != nil || !ok {
		t.Fatalf("ClaimNext() error=%v, ok=%v", err, ok)
	}

	// Schedule retry far in the future (10 minutes from now)
	futureAvailableAt := time.Now().Add(10 * time.Minute)
	if err := repo.ScheduleRetry(ctx, claimed.ID, "worker-1", claimed.FencingToken, futureAvailableAt, "rate limit exceeded"); err != nil {
		t.Fatalf("ScheduleRetry() error = %v", err)
	}

	// Should NOT be claimable right now because available_at is in the future
	_, ok, err = repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if ok {
		t.Fatal("ClaimNext() claimed task with future available_at; expected no task")
	}

	// Now move available_at to the past
	pastAvailableAt := time.Now().Add(-1 * time.Second)
	_, err = db.ExecContext(ctx, `UPDATE tasks SET available_at = $1 WHERE id = $2`, pastAvailableAt, id)
	if err != nil {
		t.Fatalf("update available_at: %v", err)
	}

	// Should now be claimed immediately!
	claimedAfter, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if !ok || claimedAfter.ID != id {
		t.Fatalf("expected to claim %q after available_at arrived, got ok=%v, id=%q", id, ok, claimedAfter.ID)
	}
	if claimedAfter.Attempts != 2 {
		t.Errorf("claimed Attempts = %d, want 2", claimedAfter.Attempts)
	}
}

func TestTaskRepository_ConcurrentWorkers(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	const numTasks = 30
	const numWorkers = 6

	taskIDs := make([]string, numTasks)
	for i := 0; i < numTasks; i++ {
		taskIDs[i] = fmt.Sprintf("test-concurrent-%03d", i)
		insertTestTask(t, db, taskIDs[i], "pending")
	}

	var claimedCount int64
	var mu sync.Mutex
	claimedBy := make(map[string]int) // taskID -> workerID
	duplicateClaims := make([]string, 0)

	var wg sync.WaitGroup
	for wID := 1; wID <= numWorkers; wID++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			wName := fmt.Sprintf("worker-%d", workerID)
			for {
				tClaimed, ok, err := repo.ClaimNext(ctx, wName, task.DefaultLeaseDuration)
				if err != nil {
					t.Errorf("worker %d: ClaimNext() error: %v", workerID, err)
					return
				}
				if !ok {
					// No more tasks currently available
					return
				}

				mu.Lock()
				if prevWorker, exists := claimedBy[tClaimed.ID]; exists {
					duplicateClaims = append(duplicateClaims, fmt.Sprintf("task %s claimed by both %d and %d", tClaimed.ID, prevWorker, workerID))
				}
				claimedBy[tClaimed.ID] = workerID
				claimedCount++
				mu.Unlock()

				// Complete task
				if err := repo.Complete(ctx, tClaimed.ID, wName, tClaimed.FencingToken); err != nil {
					t.Errorf("worker %d: Complete(%s) error: %v", workerID, tClaimed.ID, err)
				}
			}
		}(wID)
	}

	wg.Wait()

	if len(duplicateClaims) > 0 {
		t.Fatalf("detected duplicate concurrent claims: %v", duplicateClaims)
	}

	if int(claimedCount) != numTasks {
		t.Errorf("total claimed tasks = %d, want %d", claimedCount, numTasks)
	}

	for _, id := range taskIDs {
		taskRow, err := repo.GetByID(ctx, id)
		if err != nil {
			t.Errorf("GetByID(%s) error = %v", id, err)
			continue
		}
		if taskRow.Status != task.StatusCompleted {
			t.Errorf("task %s Status = %q, want 'completed'", id, taskRow.Status)
		}
		if taskRow.Attempts != 1 {
			t.Errorf("task %s Attempts = %d, want 1", id, taskRow.Attempts)
		}
	}
}

func TestTaskRepository_ExpiredLease_ReclaimAndFencing(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	id := "test-expired-lease-001"
	insertTestTask(t, db, id, "pending")

	claimed1, ok, err := repo.ClaimNext(ctx, "worker-1", 60*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("ClaimNext() worker-1 error=%v ok=%v", err, ok)
	}
	if claimed1.FencingToken != 1 || claimed1.Attempts != 1 {
		t.Fatalf("initial claim token=%d attempts=%d, want 1/1", claimed1.FencingToken, claimed1.Attempts)
	}

	// Before lease expires, another worker cannot reclaim it.
	if _, ok, err := repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration); err != nil || ok {
		t.Fatalf("expected no claim before lease expiry, got ok=%v err=%v", ok, err)
	}

	time.Sleep(90 * time.Millisecond)

	// After lease expires, worker-2 safely reclaims it.
	claimed2, ok, err := repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration)
	if err != nil || !ok {
		t.Fatalf("ClaimNext() worker-2 error=%v ok=%v", err, ok)
	}
	if claimed2.ID != id {
		t.Fatalf("reclaimed ID = %q, want %q", claimed2.ID, id)
	}
	if claimed2.Attempts != 2 {
		t.Errorf("reclaimed Attempts = %d, want 2", claimed2.Attempts)
	}
	if claimed2.FencingToken != 2 {
		t.Errorf("reclaimed FencingToken = %d, want 2", claimed2.FencingToken)
	}
	if claimed2.WorkerID == nil || *claimed2.WorkerID != "worker-2" {
		t.Errorf("reclaimed WorkerID = %v, want 'worker-2'", claimed2.WorkerID)
	}

	// Old worker attempts with stale fencing token must all be rejected.
	if err := repo.Complete(ctx, id, "worker-1", claimed1.FencingToken); !errors.Is(err, task.ErrLeaseLost) {
		t.Errorf("old worker Complete() err = %v, want ErrLeaseLost", err)
	}
	if err := repo.Fail(ctx, id, "worker-1", claimed1.FencingToken, "stale failure"); !errors.Is(err, task.ErrLeaseLost) {
		t.Errorf("old worker Fail() err = %v, want ErrLeaseLost", err)
	}
	if err := repo.ScheduleRetry(ctx, id, "worker-1", claimed1.FencingToken, time.Now(), "stale retry"); !errors.Is(err, task.ErrLeaseLost) {
		t.Errorf("old worker ScheduleRetry() err = %v, want ErrLeaseLost", err)
	}
	if err := repo.RenewLease(ctx, id, "worker-1", claimed1.FencingToken, task.DefaultLeaseDuration); !errors.Is(err, task.ErrLeaseLost) {
		t.Errorf("old worker RenewLease() err = %v, want ErrLeaseLost", err)
	}

	// Current owner completes successfully.
	if err := repo.Complete(ctx, id, "worker-2", claimed2.FencingToken); err != nil {
		t.Fatalf("worker-2 Complete() error = %v", err)
	}

	got, err := repo.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != task.StatusCompleted {
		t.Errorf("Status = %q, want completed", got.Status)
	}
	if got.FencingToken != 2 {
		t.Errorf("FencingToken = %d, want 2", got.FencingToken)
	}
}

func TestTaskRepository_RenewLease_DelayedHeartbeat(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	id := "test-renew-lease-001"
	insertTestTask(t, db, id, "pending")

	claimed, ok, err := repo.ClaimNext(ctx, "worker-1", 150*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("ClaimNext() error=%v ok=%v", err, ok)
	}

	// Delayed heartbeat arrives before lease expires and extends it.
	time.Sleep(80 * time.Millisecond)
	if err := repo.RenewLease(ctx, id, "worker-1", claimed.FencingToken, 150*time.Millisecond); err != nil {
		t.Fatalf("RenewLease() error = %v", err)
	}

	// Past the original 150ms deadline, task is still leased so worker-2 cannot claim it.
	time.Sleep(90 * time.Millisecond)
	if _, ok, err := repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration); err != nil || ok {
		t.Fatalf("expected task to remain leased after renewal, got ok=%v err=%v", ok, err)
	}

	// Once the renewed lease expires, RenewLease itself must reject stale renewal.
	time.Sleep(120 * time.Millisecond)
	if err := repo.RenewLease(ctx, id, "worker-1", claimed.FencingToken, 150*time.Millisecond); !errors.Is(err, task.ErrLeaseLost) {
		t.Errorf("RenewLease() after expiry err = %v, want ErrLeaseLost", err)
	}
}

func TestTaskRepository_ExpiredLease_MaxAttemptsExhausted(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	expiredID := "test-crash-exhausted-001"
	freshID := "test-crash-fresh-002"
	insertTestTask(t, db, expiredID, "pending")

	for attempt := 1; attempt <= task.DefaultMaxAttempts; attempt++ {
		wName := fmt.Sprintf("crashed-worker-%d", attempt)
		claimed, ok, err := repo.ClaimNext(ctx, wName, 40*time.Millisecond)
		if err != nil || !ok || claimed.ID != expiredID {
			t.Fatalf("attempt %d: ClaimNext() ok=%v id=%q err=%v", attempt, ok, claimed.ID, err)
		}
		if claimed.Attempts != attempt {
			t.Fatalf("attempt %d: Attempts = %d, want %d", attempt, claimed.Attempts, attempt)
		}
		time.Sleep(60 * time.Millisecond)
	}

	// Insert a fresh task as well; ClaimNext should mark the exhausted task failed and claim the fresh one.
	insertTestTask(t, db, freshID, "pending")

	claimedFresh, ok, err := repo.ClaimNext(ctx, "healthy-worker", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if !ok || claimedFresh.ID != freshID {
		t.Fatalf("ClaimNext() got ok=%v id=%q, want %q", ok, claimedFresh.ID, freshID)
	}

	exhausted, err := repo.GetByID(ctx, expiredID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if exhausted.Status != task.StatusFailed {
		t.Errorf("exhausted Status = %q, want %q", exhausted.Status, task.StatusFailed)
	}
	if exhausted.Attempts != task.DefaultMaxAttempts {
		t.Errorf("exhausted Attempts = %d, want %d", exhausted.Attempts, task.DefaultMaxAttempts)
	}
	if exhausted.WorkerID != nil || exhausted.LeaseExpiresAt != nil {
		t.Errorf("expected cleared lease on failed task, got worker=%v lease=%v", exhausted.WorkerID, exhausted.LeaseExpiresAt)
	}
}

func TestTaskRepository_ConcurrentRecovery(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	const numTasks = 15
	const numWorkers = 6

	taskIDs := make([]string, numTasks)
	for i := 0; i < numTasks; i++ {
		taskIDs[i] = fmt.Sprintf("test-concurrent-recovery-%03d", i)
		insertTestTask(t, db, taskIDs[i], "pending")
	}

	// Simulate a worker claiming all tasks and crashing before completion.
	for i := 0; i < numTasks; i++ {
		_, ok, err := repo.ClaimNext(ctx, "crashed-worker", 200*time.Millisecond)
		if err != nil || !ok {
			t.Fatalf("initial claim %d failed: ok=%v err=%v", i, ok, err)
		}
	}

	time.Sleep(250 * time.Millisecond)

	var recoveredCount int64
	var mu sync.Mutex
	recoveredBy := make(map[string]string)
	duplicateRecoveries := make([]string, 0)

	var wg sync.WaitGroup
	for wID := 1; wID <= numWorkers; wID++ {
		wg.Add(1)
		go func(workerNum int) {
			defer wg.Done()
			wName := fmt.Sprintf("recovery-worker-%d", workerNum)

			for {
				claimed, ok, err := repo.ClaimNext(ctx, wName, task.DefaultLeaseDuration)
				if err != nil {
					t.Errorf("%s: ClaimNext() error: %v", wName, err)
					return
				}
				if !ok {
					return
				}

				mu.Lock()
				if prev, exists := recoveredBy[claimed.ID]; exists {
					duplicateRecoveries = append(duplicateRecoveries, fmt.Sprintf("%s recovered by %s and %s", claimed.ID, prev, wName))
				}
				recoveredBy[claimed.ID] = wName
				recoveredCount++
				mu.Unlock()

				if err := repo.Complete(ctx, claimed.ID, wName, claimed.FencingToken); err != nil {
					t.Errorf("%s: Complete(%s) error: %v", wName, claimed.ID, err)
				}
			}
		}(wID)
	}

	wg.Wait()

	if len(duplicateRecoveries) > 0 {
		t.Fatalf("detected duplicate concurrent recoveries: %v", duplicateRecoveries)
	}
	if int(recoveredCount) != numTasks {
		t.Errorf("recoveredCount = %d, want %d", recoveredCount, numTasks)
	}

	for _, id := range taskIDs {
		got, err := repo.GetByID(ctx, id)
		if err != nil {
			t.Errorf("GetByID(%s) error = %v", id, err)
			continue
		}
		if got.Status != task.StatusCompleted {
			t.Errorf("task %s Status = %q, want completed", id, got.Status)
		}
		if got.Attempts != 2 {
			t.Errorf("task %s Attempts = %d, want 2", id, got.Attempts)
		}
		if got.FencingToken != 2 {
			t.Errorf("task %s FencingToken = %d, want 2", id, got.FencingToken)
		}
	}
}

func TestTaskRepository_CreateOrGet_Idempotency(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	idemKey := "test-repo-idem-key-001"
	t.Cleanup(func() {
		_, _ = db.ExecContext(ctx, `DELETE FROM tasks WHERE idempotency_key = $1`, idemKey)
	})

	first := task.Task{
		ID:             "test-idem-001",
		Type:           "email.send",
		Payload:        json.RawMessage(`{"a":1,"b":2}`),
		IdempotencyKey: idemKey,
	}

	got1, created1, err := repo.CreateOrGet(ctx, first)
	if err != nil {
		t.Fatalf("first CreateOrGet() error = %v", err)
	}
	if !created1 {
		t.Fatal("expected created1 = true")
	}
	if got1.ID != first.ID || got1.IdempotencyKey != idemKey {
		t.Errorf("got1 = (%q, %q), want (%q, %q)", got1.ID, got1.IdempotencyKey, first.ID, idemKey)
	}

	// Duplicate with semantically equivalent JSONB payload (different key order/whitespace).
	dup := task.Task{
		ID:             "test-idem-002",
		Type:           "email.send",
		Payload:        json.RawMessage(`{ "b" : 2, "a" : 1 }`),
		IdempotencyKey: idemKey,
	}

	got2, created2, err := repo.CreateOrGet(ctx, dup)
	if err != nil {
		t.Fatalf("duplicate CreateOrGet() error = %v", err)
	}
	if created2 {
		t.Fatal("expected created2 = false for duplicate submission")
	}
	if got2.ID != first.ID {
		t.Errorf("duplicate returned ID = %q, want existing %q", got2.ID, first.ID)
	}

	// Reuse with different payload must fail with ErrIdempotencyConflict.
	diffPayload := task.Task{
		ID:             "test-idem-003",
		Type:           "email.send",
		Payload:        json.RawMessage(`{"a":1,"b":999}`),
		IdempotencyKey: idemKey,
	}
	if _, _, err := repo.CreateOrGet(ctx, diffPayload); !errors.Is(err, task.ErrIdempotencyConflict) {
		t.Errorf("different payload CreateOrGet() error = %v, want ErrIdempotencyConflict", err)
	}

	// Reuse with different type must also fail with ErrIdempotencyConflict.
	diffType := task.Task{
		ID:             "test-idem-004",
		Type:           "report.generate",
		Payload:        json.RawMessage(`{"a":1,"b":2}`),
		IdempotencyKey: idemKey,
	}
	if _, _, err := repo.CreateOrGet(ctx, diffType); !errors.Is(err, task.ErrIdempotencyConflict) {
		t.Errorf("different type CreateOrGet() error = %v, want ErrIdempotencyConflict", err)
	}
}

func TestTaskRepository_CreateOrGet_ConcurrentDuplicates(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	idemKey := "test-repo-idem-concurrent-001"
	t.Cleanup(func() {
		_, _ = db.ExecContext(ctx, `DELETE FROM tasks WHERE idempotency_key = $1`, idemKey)
	})

	const callers = 10
	var wg sync.WaitGroup
	start := make(chan struct{})

	type result struct {
		id      string
		created bool
		err     error
	}
	results := make([]result, callers)

	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			tk, created, err := repo.CreateOrGet(ctx, task.Task{
				ID:             fmt.Sprintf("test-idem-conc-%02d", idx),
				Type:           "email.send",
				Payload:        json.RawMessage(`{"to":"user@example.com"}`),
				IdempotencyKey: idemKey,
			})
			results[idx] = result{id: tk.ID, created: created, err: err}
		}(i)
	}

	close(start)
	wg.Wait()

	createdCount := 0
	var canonicalID string
	for i, r := range results {
		if r.err != nil {
			t.Fatalf("caller %d error = %v", i, r.err)
		}
		if r.created {
			createdCount++
		}
		if canonicalID == "" {
			canonicalID = r.id
		} else if r.id != canonicalID {
			t.Errorf("caller %d got ID %q, want %q", i, r.id, canonicalID)
		}
	}

	if createdCount != 1 {
		t.Errorf("createdCount = %d, want 1", createdCount)
	}

	var rowCount int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE idempotency_key = $1`, idemKey).Scan(&rowCount); err != nil {
		t.Fatalf("count tasks: %v", err)
	}
	if rowCount != 1 {
		t.Errorf("DB row count = %d, want 1", rowCount)
	}
}

func TestEmailDelivery_UniqueConstraint(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	taskID := "test-email-unique-001"
	_, err := db.ExecContext(
		ctx,
		`INSERT INTO tasks (id, type, payload, status) VALUES ($1, $2, $3, $4)`,
		taskID,
		"email.send",
		`{"to":"a@example.com"}`,
		task.StatusPending,
	)
	if err != nil {
		t.Fatalf("insert email task %q: %v", taskID, err)
	}
	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, taskID); err != nil {
			t.Errorf("clean up email task %q: %v", taskID, err)
		}
	})

	inserted, err := repo.RecordEmailDelivery(ctx, taskID, "email-op-unique-001", json.RawMessage(`{"to":"a@example.com"}`))
	if err != nil {
		t.Fatalf("first RecordEmailDelivery() error = %v", err)
	}
	if !inserted {
		t.Fatal("expected inserted = true on first insert")
	}

	inserted2, err := repo.RecordEmailDelivery(ctx, taskID, "email-op-unique-001", json.RawMessage(`{"to":"a@example.com"}`))
	if err != nil {
		t.Fatalf("duplicate RecordEmailDelivery() error = %v", err)
	}
	if inserted2 {
		t.Fatal("expected inserted = false on duplicate idempotency_key")
	}

	if got := countEmailDeliveriesByKey(t, db, "email-op-unique-001"); got != 1 {
		t.Errorf("email_deliveries count = %d, want 1", got)
	}
}

type mockRepoMetrics struct {
	mu               sync.Mutex
	failed           []string
	recoveries       int
	opPhaseDurations map[string]map[string][]time.Duration
}

func (m *mockRepoMetrics) TaskFailed(taskType string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed = append(m.failed, taskType)
}

func (m *mockRepoMetrics) WorkerLeaseRecovered() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recoveries++
}

func (m *mockRepoMetrics) ObserveDBOperationPhaseDuration(operation, phase string, duration time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.opPhaseDurations == nil {
		m.opPhaseDurations = make(map[string]map[string][]time.Duration)
	}
	if m.opPhaseDurations[operation] == nil {
		m.opPhaseDurations[operation] = make(map[string][]time.Duration)
	}
	m.opPhaseDurations[operation][phase] = append(m.opPhaseDurations[operation][phase], duration)
}

func TestTaskRepository_GetQueueStats(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	// Empty queue returns zeros.
	stats, err := repo.GetQueueStats(ctx)
	if err != nil {
		t.Fatalf("GetQueueStats() error = %v", err)
	}
	if stats.Pending != 0 || stats.Processing != 0 || stats.RetryWait != 0 || stats.OldestPendingAgeSeconds != 0 {
		t.Fatalf("empty queue stats = %+v, want all zeros", stats)
	}

	// Insert eligible pending tasks (one older by 15s, one newer by 2s), one future pending, one processing, one retry_wait, one completed.
	insert := func(id, status string, createdOffset, availableOffset time.Duration) {
		t.Helper()
		_, err := db.ExecContext(
			ctx,
			`INSERT INTO tasks (id, type, payload, status, created_at, available_at)
			 VALUES ($1, 'email.send', '{}', $2, NOW() + make_interval(secs => $3), NOW() + make_interval(secs => $4))`,
			id,
			status,
			createdOffset.Seconds(),
			availableOffset.Seconds(),
		)
		if err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
		t.Cleanup(func() {
			_, _ = db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, id)
		})
	}

	insert("stats-pending-old", task.StatusPending, -15*time.Second, -1*time.Second)
	insert("stats-pending-new", task.StatusPending, -2*time.Second, 0)
	insert("stats-pending-future", task.StatusPending, -60*time.Second, 60*time.Second) // Not eligible yet.
	insert("stats-processing", task.StatusProcessing, -5*time.Second, 0)
	insert("stats-retry-wait", task.StatusRetryWait, -10*time.Second, 30*time.Second)
	insert("stats-completed", task.StatusCompleted, -30*time.Second, 0)

	stats, err = repo.GetQueueStats(ctx)
	if err != nil {
		t.Fatalf("GetQueueStats() error = %v", err)
	}
	if stats.Pending != 2 {
		t.Errorf("Pending = %d, want 2", stats.Pending)
	}
	if stats.Processing != 1 {
		t.Errorf("Processing = %d, want 1", stats.Processing)
	}
	if stats.RetryWait != 1 {
		t.Errorf("RetryWait = %d, want 1", stats.RetryWait)
	}
	if stats.OldestPendingAgeSeconds < 14.0 || stats.OldestPendingAgeSeconds > 20.0 {
		t.Errorf("OldestPendingAgeSeconds = %v, want ~15s", stats.OldestPendingAgeSeconds)
	}
}

func TestTaskRepository_ClaimNext_Metrics(t *testing.T) {
	db := openTestDB(t)
	m := &mockRepoMetrics{}
	repo := postgres.NewTaskRepository(db).WithMetrics(m)
	ctx := context.Background()

	// Fresh pending task should NOT count as lease recovery.
	insertTestTask(t, db, "metrics-fresh-001", task.StatusPending)
	claimed, ok, err := repo.ClaimNext(ctx, "worker-1", 40*time.Millisecond)
	if err != nil || !ok || claimed.ID != "metrics-fresh-001" {
		t.Fatalf("ClaimNext fresh failed: ok=%v err=%v", ok, err)
	}
	if m.recoveries != 0 {
		t.Errorf("recoveries after fresh claim = %d, want 0", m.recoveries)
	}

	// Let lease expire, then reclaim => increments recovery counter.
	time.Sleep(70 * time.Millisecond)
	reclaimed, ok, err := repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration)
	if err != nil || !ok || reclaimed.ID != "metrics-fresh-001" {
		t.Fatalf("ClaimNext recovery failed: ok=%v err=%v", ok, err)
	}
	if m.recoveries != 1 {
		t.Errorf("recoveries after expired lease reclaim = %d, want 1", m.recoveries)
	}

	// Exhausted expired lease transitions to failed and records TaskFailed.
	insertProcessingTask(
		t,
		db,
		"metrics-exhausted-001",
		"crashed-worker",
		5,
		task.DefaultMaxAttempts,
		time.Now().Add(-10*time.Millisecond),
	)
	_, ok, err = repo.ClaimNext(ctx, "worker-3", task.DefaultLeaseDuration)
	if err != nil {
		t.Fatalf("ClaimNext exhausted check error = %v", err)
	}
	if ok {
		t.Fatal("expected no task claimed when only exhausted expired task exists")
	}
	if len(m.failed) != 1 || m.failed[0] != "demo" {
		t.Errorf("failed types = %v, want ['demo']", m.failed)
	}
	if m.recoveries != 1 {
		t.Errorf("recoveries = %d, want 1", m.recoveries)
	}
}

func TestTaskRepository_ClaimNext_StructuredLogs(t *testing.T) {
	db := openTestDB(t)
	var buf bytes.Buffer
	repo := postgres.NewTaskRepository(db).WithLogger(logging.New(&buf))
	ctx := context.Background()

	// Fresh claim emits no logs.
	insertTestTask(t, db, "log-fresh-001", task.StatusPending)
	claimed, ok, err := repo.ClaimNext(ctx, "worker-log-1", 40*time.Millisecond)
	if err != nil || !ok || claimed.ID != "log-fresh-001" {
		t.Fatalf("ClaimNext fresh failed: ok=%v err=%v", ok, err)
	}
	if buf.Len() != 0 {
		t.Fatalf("expected no logs on fresh claim, got: %s", buf.String())
	}

	// Expired lease reclaim emits Lease recovered at WARN.
	time.Sleep(70 * time.Millisecond)
	reclaimed, ok, err := repo.ClaimNext(ctx, "worker-log-2", task.DefaultLeaseDuration)
	if err != nil || !ok || reclaimed.ID != "log-fresh-001" {
		t.Fatalf("ClaimNext recovery failed: ok=%v err=%v", ok, err)
	}

	var recEntry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &recEntry); err != nil {
		t.Fatalf("unmarshal Lease recovered log: %v\nraw: %s", err, buf.String())
	}
	if recEntry["level"] != "WARN" || recEntry["msg"] != "Lease recovered" {
		t.Errorf("recEntry = %+v, want WARN Lease recovered", recEntry)
	}
	if recEntry[logging.FieldTaskID] != "log-fresh-001" ||
		recEntry[logging.FieldTaskType] != "demo" ||
		recEntry[logging.FieldWorkerID] != "worker-log-2" ||
		recEntry[logging.FieldAttempt] != float64(2) {
		t.Errorf("unexpected Lease recovered fields: %+v", recEntry)
	}

	buf.Reset()

	// Exhausted expired lease emits Task permanently failed at ERROR.
	insertProcessingTask(
		t,
		db,
		"log-exhausted-001",
		"crashed-worker",
		5,
		task.DefaultMaxAttempts,
		time.Now().Add(-10*time.Millisecond),
	)
	_, ok, err = repo.ClaimNext(ctx, "worker-log-3", task.DefaultLeaseDuration)
	if err != nil || ok {
		t.Fatalf("ClaimNext exhausted got ok=%v err=%v, want ok=false err=nil", ok, err)
	}

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 || lines[0] == "" {
		t.Fatalf("expected 1 log line, got %q", buf.String())
	}
	var failEntry map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &failEntry); err != nil {
		t.Fatalf("unmarshal Task permanently failed log: %v", err)
	}
	if failEntry["level"] != "ERROR" || failEntry["msg"] != "Task permanently failed" {
		t.Errorf("failEntry = %+v, want ERROR Task permanently failed", failEntry)
	}
	if failEntry[logging.FieldTaskID] != "log-exhausted-001" ||
		failEntry[logging.FieldTaskType] != "demo" ||
		failEntry[logging.FieldAttempt] != float64(task.DefaultMaxAttempts) ||
		failEntry[logging.FieldError] != "max attempts exhausted: lease expired" {
		t.Errorf("unexpected Task permanently failed fields: %+v", failEntry)
	}
}

func TestTaskRepository_OperationLatencies(t *testing.T) {
	db := openTestDB(t)
	m := &mockRepoMetrics{}
	repo := postgres.NewTaskRepository(db).WithMetrics(m)
	ctx := context.Background()

	id := fmt.Sprintf("op-lat-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, id)
	})

	_, created, err := repo.CreateOrGet(ctx, task.Task{
		ID:             id,
		Type:           "demo",
		Payload:        json.RawMessage(`{}`),
		IdempotencyKey: id,
	})
	if err != nil || !created {
		t.Fatalf("CreateOrGet() = (%v, %v), want created=true err=nil", created, err)
	}

	claimed, ok, err := repo.ClaimNext(ctx, "op-lat-worker", 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("ClaimNext() = (%v, %v), want ok=true err=nil", ok, err)
	}

	if err := repo.RenewLease(ctx, claimed.ID, "op-lat-worker", claimed.FencingToken, 10*time.Second); err != nil {
		t.Fatalf("RenewLease() error = %v", err)
	}

	if err := repo.Complete(ctx, claimed.ID, "op-lat-worker", claimed.FencingToken); err != nil {
		t.Fatalf("Complete() error = %v", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for _, op := range []string{"create_or_get", "claim_next", "renew_lease", "complete"} {
		for _, phase := range []string{"conn_acquire", "query_exec", "total"} {
			if len(m.opPhaseDurations[op][phase]) == 0 {
				t.Errorf("expected at least one recorded duration for (%q, %q)", op, phase)
			}
		}
	}
}
