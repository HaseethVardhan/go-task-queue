package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()

	connString := os.Getenv("TEST_DATABASE_URL")
	if connString == "" {
		t.Fatal("TEST_DATABASE_URL must point to the dedicated test database")
	}

	u, err := url.Parse(connString)
	if err != nil {
		t.Fatalf("parse TEST_DATABASE_URL: %v", err)
	}

	if u.Path != "/gotask_test" {
		t.Fatalf("refusing to run tests against database %q; expected gotask_test", u.Path)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	db, err := OpenPostgres(ctx, connString)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}

	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close test database: %v", err)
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

func TestTaskRepository_CreateAndGetByID(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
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
	repo := NewTaskRepository(db)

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
	repo := NewTaskRepository(db)

	_, err := repo.GetByID(context.Background(), "nonexistent-task")
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("GetByID() error = %v, want %v", err, sql.ErrNoRows)
	}
}

func TestTaskRepository_ClaimNext(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	ctx := context.Background()

	insertTestTask(t, db, "claim-test-001", "pending")

	got, ok, err := repo.ClaimNext(ctx)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if !ok {
		t.Fatal("ClaimNext() returned no task, want one")
	}
	if got.ID != "claim-test-001" {
		t.Fatalf("claimed ID = %q, want %q", got.ID, "claim-test-001")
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
	repo := NewTaskRepository(db)
	ctx := context.Background()

	// This test requires a clean test database with no pending tasks.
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
			"test database has %d pending tasks; clean the test database before running this test",
			count,
		)
	}

	_, ok, err := repo.ClaimNext(ctx)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if ok {
		t.Fatal("ClaimNext() returned a task; want no task")
	}
}

func TestTaskRepository_Complete(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	ctx := context.Background()

	insertTestTask(t, db, "complete-test-001", "processing")

	if err := repo.Complete(ctx, "complete-test-001"); err != nil {
		t.Fatalf("Complete() error = %v", err)
	}

	var status string
	err := db.QueryRowContext(
		ctx,
		`SELECT status FROM tasks WHERE id = $1`,
		"complete-test-001",
	).Scan(&status)
	if err != nil {
		t.Fatalf("query task status: %v", err)
	}

	if status != "completed" {
		t.Errorf("status = %q, want %q", status, "completed")
	}
}

func TestTaskRepository_Complete_InvalidStatus(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)

	insertTestTask(t, db, "complete-pending-001", "pending")

	err := repo.Complete(context.Background(), "complete-pending-001")
	if err == nil {
		t.Fatal("Complete() expected an error for a pending task")
	}
}

func TestTaskRepository_Complete_NotFound(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)

	err := repo.Complete(context.Background(), "complete-missing-001")
	if err == nil {
		t.Fatal("Complete() expected an error for a missing task")
	}
}

func TestTaskRepository_Fail(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	ctx := context.Background()

	insertTestTask(t, db, "fail-test-001", "processing")

	if err := repo.Fail(ctx, "fail-test-001"); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}

	var status string
	err := db.QueryRowContext(
		ctx,
		`SELECT status FROM tasks WHERE id = $1`,
		"fail-test-001",
	).Scan(&status)
	if err != nil {
		t.Fatalf("query task status: %v", err)
	}

	if status != "failed" {
		t.Errorf("status = %q, want %q", status, "failed")
	}
}

func TestTaskRepository_Fail_InvalidStatus(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)

	insertTestTask(t, db, "fail-pending-001", "pending")

	err := repo.Fail(context.Background(), "fail-pending-001")
	if err == nil {
		t.Fatal("Fail() expected an error for a pending task")
	}
}

func TestTaskRepository_Fail_NotFound(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)

	err := repo.Fail(context.Background(), "fail-missing-001")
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
	repo := NewTaskRepository(db)
	ctx := context.Background()

	id := "test-retry-success-001"
	insertTestTask(t, db, id, "pending")

	// 1. Initial claim: status -> processing, attempts = 1
	claimed, ok, err := repo.ClaimNext(ctx)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if !ok || claimed.ID != id {
		t.Fatalf("expected to claim task %q, got ok=%v, id=%q", id, ok, claimed.ID)
	}
	if claimed.Attempts != 1 {
		t.Errorf("claimed Attempts = %d, want 1", claimed.Attempts)
	}
	if claimed.LastAttemptAt == nil {
		t.Error("claimed LastAttemptAt is nil, want non-nil")
	}

	// 2. Retryable failure: schedule retry for available_at in the past so it's immediately claimable
	retryErr := "temporary network timeout"
	pastAvailableAt := time.Now().Add(-100 * time.Millisecond)
	if err := repo.ScheduleRetry(ctx, id, pastAvailableAt, retryErr); err != nil {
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

	// 3. Second claim: status -> processing, attempts = 2
	claimed2, ok, err := repo.ClaimNext(ctx)
	if err != nil {
		t.Fatalf("ClaimNext() 2nd time error = %v", err)
	}
	if !ok || claimed2.ID != id {
		t.Fatalf("expected to claim task %q on retry, got ok=%v, id=%q", id, ok, claimed2.ID)
	}
	if claimed2.Attempts != 2 {
		t.Errorf("claimed Attempts = %d, want 2", claimed2.Attempts)
	}

	// 4. Successful execution: complete task
	if err := repo.Complete(ctx, id); err != nil {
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
}

func TestTaskRepository_ExhaustedAttempts(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	ctx := context.Background()

	id := "test-exhausted-001"
	insertTestTask(t, db, id, "pending")

	maxAttempts := 5

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		claimed, ok, err := repo.ClaimNext(ctx)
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
			if err := repo.ScheduleRetry(ctx, id, time.Now().Add(-10*time.Millisecond), fmt.Sprintf("failure on attempt %d", attempt)); err != nil {
				t.Fatalf("attempt %d: ScheduleRetry() error = %v", attempt, err)
			}
		} else {
			// Max attempts exhausted: mark failed
			if err := repo.Fail(ctx, id, "max attempts exhausted"); err != nil {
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
	_, ok, err := repo.ClaimNext(ctx)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if ok {
		t.Fatal("ClaimNext() claimed a failed task; want none")
	}
}

func TestTaskRepository_PermanentFailure(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	ctx := context.Background()

	id := "test-perm-fail-001"
	insertTestTask(t, db, id, "pending")

	claimed, ok, err := repo.ClaimNext(ctx)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if !ok || claimed.ID != id {
		t.Fatalf("expected to claim %q, got ok=%v", id, ok)
	}

	permErr := "permanent failure: invalid json syntax"
	if err := repo.Fail(ctx, id, permErr); err != nil {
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
	_, ok, err = repo.ClaimNext(ctx)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if ok {
		t.Fatal("ClaimNext() claimed task; want none")
	}
}

func TestTaskRepository_DelayedRetries(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	ctx := context.Background()

	id := "test-delayed-retry-001"
	insertTestTask(t, db, id, "pending")

	// Claim it
	claimed, ok, err := repo.ClaimNext(ctx)
	if err != nil || !ok {
		t.Fatalf("ClaimNext() error=%v, ok=%v", err, ok)
	}

	// Schedule retry far in the future (10 minutes from now)
	futureAvailableAt := time.Now().Add(10 * time.Minute)
	if err := repo.ScheduleRetry(ctx, claimed.ID, futureAvailableAt, "rate limit exceeded"); err != nil {
		t.Fatalf("ScheduleRetry() error = %v", err)
	}

	// Should NOT be claimable right now because available_at is in the future
	_, ok, err = repo.ClaimNext(ctx)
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
	claimedAfter, ok, err := repo.ClaimNext(ctx)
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
	repo := NewTaskRepository(db)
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

			for {
				tClaimed, ok, err := repo.ClaimNext(ctx)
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
				if err := repo.Complete(ctx, tClaimed.ID); err != nil {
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
