package storage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/api"
	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/service"
	"github.com/HaseethVardhan/go-task-queue/internal/simulation"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
	"github.com/HaseethVardhan/go-task-queue/internal/worker"
)

func newTestAPIMux(repo *TaskRepository) *http.ServeMux {
	mux := http.NewServeMux()
	h := api.NewHandler(service.NewTaskService(repo), repo)
	h.RegisterRoutes(mux)
	return mux
}

func submitTaskViaAPI(t *testing.T, mux *http.ServeMux, idempotencyKey, taskType string, payload json.RawMessage) (int, string) {
	t.Helper()

	body, err := json.Marshal(map[string]any{
		"type":    taskType,
		"payload": payload,
	})
	if err != nil {
		t.Fatalf("marshal submit body: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewReader(body))
	req.Header.Set("Idempotency-Key", idempotencyKey)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	var resp struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	if rec.Code == http.StatusAccepted || rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode submit response: %v", err)
		}
	}
	return rec.Code, resp.ID
}

func waitForTaskStatus(t *testing.T, repo *TaskRepository, taskID string, wantStatus task.Status, timeout time.Duration) task.Task {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		got, err := repo.GetByID(context.Background(), taskID)
		if err == nil && got.Status == wantStatus {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %q did not reach status %q within %v (last=%+v, err=%v)", taskID, wantStatus, timeout, got, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func runWorkerUntilStopped(ctx context.Context, w *worker.Worker) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Start(ctx)
	}()
	return done
}

func TestDLQ_ExhaustedRetriesAppearInDLQ(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	mux := newTestAPIMux(repo)

	idemKey := fmt.Sprintf("dlq-exhausted-%d", time.Now().UnixNano())
	code, taskID := submitTaskViaAPI(t, mux, idemKey, "test.flaky", json.RawMessage(`{"x":1}`))
	if code != http.StatusAccepted || taskID == "" {
		t.Fatalf("submit failed: status=%d id=%q", code, taskID)
	}
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, taskID)
	})

	reg := handler.NewRegistry()
	if err := reg.Register("test.flaky", func(ctx context.Context, tk task.Task) error {
		return task.NewRetryableError(errors.New("upstream 503"))
	}); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	wCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	w := worker.New(1, repo, reg).
		WithWorkerID("dlq-exhaust-worker").
		WithRetryPolicy(task.RetryPolicy{
			MaxAttempts: task.DefaultMaxAttempts,
			BaseDelay:   5 * time.Millisecond,
			MaxDelay:    15 * time.Millisecond,
		})
	done := runWorkerUntilStopped(wCtx, w)

	failedTask := waitForTaskStatus(t, repo, taskID, task.StatusFailed, 4*time.Second)
	cancel()
	<-done

	if failedTask.Attempts != task.DefaultMaxAttempts {
		t.Errorf("Attempts = %d, want %d", failedTask.Attempts, task.DefaultMaxAttempts)
	}
	if failedTask.LastError == nil || *failedTask.LastError != "upstream 503" {
		t.Errorf("LastError = %v, want 'upstream 503'", failedTask.LastError)
	}

	// Inspect single DLQ item via GET /dlq/{id}.
	getRec := httptest.NewRecorder()
	mux.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/dlq/"+taskID, nil))
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET /dlq/%s status = %d, want %d", taskID, getRec.Code, http.StatusOK)
	}
	var gotOne task.Task
	if err := json.Unmarshal(getRec.Body.Bytes(), &gotOne); err != nil {
		t.Fatalf("decode GET /dlq/{id}: %v", err)
	}
	if gotOne.ID != taskID || gotOne.Status != task.StatusFailed || gotOne.Attempts != task.DefaultMaxAttempts {
		t.Errorf("GET /dlq/{id} = %+v, want failed task with %d attempts", gotOne, task.DefaultMaxAttempts)
	}

	// Inspect list via GET /dlq.
	listRec := httptest.NewRecorder()
	mux.ServeHTTP(listRec, httptest.NewRequest(http.MethodGet, "/dlq?limit=100", nil))
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET /dlq status = %d, want %d", listRec.Code, http.StatusOK)
	}
	var list []task.Task
	if err := json.Unmarshal(listRec.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode GET /dlq: %v", err)
	}
	found := false
	for _, item := range list {
		if item.ID == taskID {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("task %q not found in GET /dlq response: %+v", taskID, list)
	}
}

func TestDLQ_PermanentFailureEntersDLQImmediately(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	mux := newTestAPIMux(repo)

	idemKey := fmt.Sprintf("dlq-perm-%d", time.Now().UnixNano())
	payload := json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0,"failureProbability":1.0,"permanent":true}`)
	code, taskID := submitTaskViaAPI(t, mux, idemKey, "email.send", payload)
	if code != http.StatusAccepted || taskID == "" {
		t.Fatalf("submit failed: status=%d id=%q", code, taskID)
	}
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, taskID)
	})

	reg := handler.NewRegistry()
	if err := simulation.RegisterHandlers(reg, repo); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}

	wCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	w := worker.New(1, repo, reg).
		WithWorkerID("dlq-perm-worker").
		WithRetryPolicy(task.RetryPolicy{
			MaxAttempts: task.DefaultMaxAttempts,
			BaseDelay:   5 * time.Millisecond,
			MaxDelay:    15 * time.Millisecond,
		})
	done := runWorkerUntilStopped(wCtx, w)

	failedTask := waitForTaskStatus(t, repo, taskID, task.StatusFailed, 4*time.Second)
	cancel()
	<-done

	if failedTask.Attempts != 1 {
		t.Errorf("permanent failure Attempts = %d, want 1 (should not wait for 5 attempts)", failedTask.Attempts)
	}

	getRec := httptest.NewRecorder()
	mux.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/dlq/"+taskID, nil))
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET /dlq/%s status = %d, want %d", taskID, getRec.Code, http.StatusOK)
	}
}

func TestDLQ_NonFailedTasksCannotBeManuallyRetried(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	mux := newTestAPIMux(repo)

	statuses := []task.Status{
		task.StatusPending,
		task.StatusProcessing,
		task.StatusRetryWait,
		task.StatusCompleted,
	}

	for _, st := range statuses {
		id := fmt.Sprintf("dlq-nonfailed-%s-%d", st, time.Now().UnixNano())
		insertTestTask(t, db, id, st)

		// GET /dlq/{id} should not treat non-failed tasks as in the DLQ.
		getRec := httptest.NewRecorder()
		mux.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/dlq/"+id, nil))
		if getRec.Code != http.StatusNotFound {
			t.Errorf("GET /dlq/%s (status=%s) code = %d, want %d", id, st, getRec.Code, http.StatusNotFound)
		}

		// POST /dlq/{id}/retry must reject non-failed tasks with 409 Conflict.
		retryRec := httptest.NewRecorder()
		mux.ServeHTTP(retryRec, httptest.NewRequest(http.MethodPost, "/dlq/"+id+"/retry", nil))
		if retryRec.Code != http.StatusConflict {
			t.Errorf("POST /dlq/%s/retry (status=%s) code = %d, want %d", id, st, retryRec.Code, http.StatusConflict)
		}

		// Status in DB must remain unchanged.
		got, err := repo.GetByID(context.Background(), id)
		if err != nil {
			t.Fatalf("GetByID(%s) error = %v", id, err)
		}
		if got.Status != st {
			t.Errorf("task %s status changed to %q, want %q", id, got.Status, st)
		}
	}

	// Missing task returns 404 Not Found.
	missingRec := httptest.NewRecorder()
	mux.ServeHTTP(missingRec, httptest.NewRequest(http.MethodPost, "/dlq/nonexistent-dlq-task/retry", nil))
	if missingRec.Code != http.StatusNotFound {
		t.Errorf("POST /dlq/nonexistent-dlq-task/retry code = %d, want %d", missingRec.Code, http.StatusNotFound)
	}
}

func TestDLQ_ConcurrentRetryCannotRequeueTwice(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	mux := newTestAPIMux(repo)
	ctx := context.Background()

	id := fmt.Sprintf("dlq-conc-retry-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.ExecContext(ctx, `DELETE FROM tasks WHERE id = $1`, id)
	})

	_, err := db.ExecContext(
		ctx,
		`INSERT INTO tasks (id, type, payload, status, attempts, last_error, last_attempt_at)
		 VALUES ($1, $2, $3, $4, $5, $6, NOW())`,
		id,
		"email.send",
		`{"to":"conc@example.com"}`,
		task.StatusFailed,
		5,
		"exhausted retries",
	)
	if err != nil {
		t.Fatalf("insert failed task: %v", err)
	}

	const callers = 10
	var wg sync.WaitGroup
	start := make(chan struct{})
	codes := make([]int, callers)

	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/dlq/"+id+"/retry", nil))
			codes[idx] = rec.Code
		}(i)
	}

	close(start)
	wg.Wait()

	okCount := 0
	conflictCount := 0
	for i, c := range codes {
		switch c {
		case http.StatusOK:
			okCount++
		case http.StatusConflict:
			conflictCount++
		default:
			t.Errorf("caller %d got unexpected status %d", i, c)
		}
	}

	if okCount != 1 {
		t.Errorf("200 OK count = %d, want 1 (codes=%v)", okCount, codes)
	}
	if conflictCount != callers-1 {
		t.Errorf("409 Conflict count = %d, want %d (codes=%v)", conflictCount, callers-1, codes)
	}

	got, err := repo.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != task.StatusPending || got.Attempts != 0 {
		t.Errorf("task after concurrent retry = (status=%q, attempts=%d), want (pending, 0)", got.Status, got.Attempts)
	}
}

func TestDLQ_ManualRetry_PreservesHistory_Completes_AndPreservesIdempotency(t *testing.T) {
	db := openTestDB(t)
	repo := NewTaskRepository(db)
	mux := newTestAPIMux(repo)
	ctx := context.Background()

	idemKey := fmt.Sprintf("dlq-e2e-idem-%d", time.Now().UnixNano())
	payload := json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0,"to":"dlq@example.com"}`)

	code, taskID := submitTaskViaAPI(t, mux, idemKey, "email.send", payload)
	if code != http.StatusAccepted || taskID == "" {
		t.Fatalf("submit failed: status=%d id=%q", code, taskID)
	}
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, taskID)
	})

	simReg := handler.NewRegistry()
	if err := simulation.RegisterHandlers(simReg, repo); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}
	realEmailHandler, err := simReg.Get("email.send")
	if err != nil {
		t.Fatalf("Get(email.send) error = %v", err)
	}

	// First execution records email delivery, then fails permanently to enter DLQ immediately.
	// Subsequent execution (after manual retry) succeeds.
	var shouldFail atomic.Bool
	shouldFail.Store(true)
	var execCount atomic.Int32

	reg := handler.NewRegistry()
	if err := reg.Register("email.send", func(hCtx context.Context, tk task.Task) error {
		execCount.Add(1)
		if err := realEmailHandler(hCtx, tk); err != nil {
			return err
		}
		if shouldFail.Load() {
			return task.NewPermanentError(errors.New("permanent downstream rejection"))
		}
		return nil
	}); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	w1Ctx, cancelW1 := context.WithTimeout(ctx, 5*time.Second)
	defer cancelW1()
	w1 := worker.New(1, repo, reg).WithWorkerID("dlq-e2e-worker-1")
	done1 := runWorkerUntilStopped(w1Ctx, w1)

	failedTask := waitForTaskStatus(t, repo, taskID, task.StatusFailed, 4*time.Second)
	cancelW1()
	<-done1

	if failedTask.Attempts != 1 {
		t.Fatalf("failed Attempts = %d, want 1", failedTask.Attempts)
	}
	if failedTask.LastError == nil || *failedTask.LastError != "permanent downstream rejection" {
		t.Fatalf("failed LastError = %v, want 'permanent downstream rejection'", failedTask.LastError)
	}
	if failedTask.LastAttemptAt == nil {
		t.Fatal("failed LastAttemptAt is nil, want timestamp")
	}
	prevErr := *failedTask.LastError
	prevAttemptAt := *failedTask.LastAttemptAt

	// Manually retry the failed task via POST /dlq/{id}/retry.
	retryRec := httptest.NewRecorder()
	mux.ServeHTTP(retryRec, httptest.NewRequest(http.MethodPost, "/dlq/"+taskID+"/retry", nil))
	if retryRec.Code != http.StatusOK {
		t.Fatalf("POST /dlq/%s/retry status = %d, want %d (body=%s)", taskID, retryRec.Code, http.StatusOK, retryRec.Body.String())
	}

	var retried task.Task
	if err := json.Unmarshal(retryRec.Body.Bytes(), &retried); err != nil {
		t.Fatalf("decode retry response: %v", err)
	}
	if retried.ID != taskID {
		t.Errorf("retried ID = %q, want %q", retried.ID, taskID)
	}
	if retried.Type != "email.send" || retried.IdempotencyKey != idemKey {
		t.Errorf("retried metadata = (type=%q, idem=%q), want (email.send, %q)", retried.Type, retried.IdempotencyKey, idemKey)
	}
	if string(retried.Payload) == "" {
		t.Error("retried payload is empty")
	}
	if retried.Status != task.StatusPending || retried.Attempts != 0 {
		t.Errorf("retried state = (status=%q, attempts=%d), want (pending, 0)", retried.Status, retried.Attempts)
	}
	// Previous failure history must be preserved.
	if retried.LastError == nil || *retried.LastError != prevErr {
		t.Errorf("retried LastError = %v, want preserved %q", retried.LastError, prevErr)
	}
	if retried.LastAttemptAt == nil || !retried.LastAttemptAt.Equal(prevAttemptAt) {
		t.Errorf("retried LastAttemptAt = %v, want preserved %v", retried.LastAttemptAt, prevAttemptAt)
	}

	// Task is no longer in DLQ after being requeued.
	dlqGetRec := httptest.NewRecorder()
	mux.ServeHTTP(dlqGetRec, httptest.NewRequest(http.MethodGet, "/dlq/"+taskID, nil))
	if dlqGetRec.Code != http.StatusNotFound {
		t.Errorf("GET /dlq/%s after manual retry status = %d, want %d", taskID, dlqGetRec.Code, http.StatusNotFound)
	}

	// Allow next execution to succeed and run worker.
	shouldFail.Store(false)
	w2Ctx, cancelW2 := context.WithTimeout(ctx, 5*time.Second)
	defer cancelW2()
	w2 := worker.New(2, repo, reg).WithWorkerID("dlq-e2e-worker-2")
	done2 := runWorkerUntilStopped(w2Ctx, w2)

	completedTask := waitForTaskStatus(t, repo, taskID, task.StatusCompleted, 4*time.Second)
	cancelW2()
	<-done2

	if completedTask.Attempts != 1 {
		t.Errorf("completed Attempts = %d, want 1", completedTask.Attempts)
	}
	if execCount.Load() != 2 {
		t.Errorf("execCount = %d, want 2", execCount.Load())
	}

	// Execution idempotency: email_deliveries must still have only 1 record.
	if deliveries := countEmailDeliveriesByKey(t, db, taskID); deliveries != 1 {
		t.Errorf("email_deliveries count = %d, want 1", deliveries)
	}

	// Submission idempotency: re-submitting with same Idempotency-Key returns 200 OK with the same task ID.
	dupCode, dupID := submitTaskViaAPI(t, mux, idemKey, "email.send", payload)
	if dupCode != http.StatusOK || dupID != taskID {
		t.Errorf("re-submit same Idempotency-Key = (status=%d, id=%q), want (200, %q)", dupCode, dupID, taskID)
	}

	// Reusing Idempotency-Key with a different payload still returns 409 Conflict.
	conflictCode, _ := submitTaskViaAPI(t, mux, idemKey, "email.send", json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0,"to":"other@example.com"}`))
	if conflictCode != http.StatusConflict {
		t.Errorf("re-submit conflicting payload status = %d, want %d", conflictCode, http.StatusConflict)
	}

	var taskRowCount int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE idempotency_key = $1`, idemKey).Scan(&taskRowCount); err != nil {
		t.Fatalf("count tasks by idempotency_key: %v", err)
	}
	if taskRowCount != 1 {
		t.Errorf("tasks row count for idempotency_key %q = %d, want 1", idemKey, taskRowCount)
	}

	// Also ensure repository GetFailedByID returns sql.ErrNoRows for completed task.
	if _, err := repo.GetFailedByID(ctx, taskID); !errors.Is(err, sql.ErrNoRows) {
		t.Errorf("GetFailedByID(%s) after completion err = %v, want sql.ErrNoRows", taskID, err)
	}
}
