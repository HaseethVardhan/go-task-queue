package worker

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type retryCall struct {
	ID          string
	AvailableAt time.Time
	LastError   string
}

type mockTaskRepository struct {
	mu          sync.Mutex
	tasks       []task.Task
	completed   []string
	failed      []string
	retried     []retryCall
	claimErr    error
	completeErr error
	failErr     error
	retryErr    error
}

func (m *mockTaskRepository) ClaimNext(
	ctx context.Context,
) (task.Task, bool, error) {
	if err := ctx.Err(); err != nil {
		return task.Task{}, false, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.claimErr != nil {
		return task.Task{}, false, m.claimErr
	}

	if len(m.tasks) == 0 {
		return task.Task{}, false, nil
	}

	t := m.tasks[0]
	m.tasks = m.tasks[1:]

	// Simulate claiming: increment attempts and set LastAttemptAt
	t.Attempts++
	now := time.Now()
	t.LastAttemptAt = &now
	t.Status = task.StatusProcessing

	return t, true, nil
}

func (m *mockTaskRepository) Complete(
	ctx context.Context,
	id string,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.completeErr != nil {
		return m.completeErr
	}

	m.completed = append(m.completed, id)
	return nil
}

func (m *mockTaskRepository) Fail(
	ctx context.Context,
	id string,
	lastError ...string,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.failErr != nil {
		return m.failErr
	}

	m.failed = append(m.failed, id)
	return nil
}

func (m *mockTaskRepository) ScheduleRetry(
	ctx context.Context,
	id string,
	availableAt time.Time,
	lastError string,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.retryErr != nil {
		return m.retryErr
	}

	m.retried = append(m.retried, retryCall{
		ID:          id,
		AvailableAt: availableAt,
		LastError:   lastError,
	})
	return nil
}

func (m *mockTaskRepository) completedIDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return append([]string(nil), m.completed...)
}

func (m *mockTaskRepository) failedIDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return append([]string(nil), m.failed...)
}

func (m *mockTaskRepository) retriedCalls() []retryCall {
	m.mu.Lock()
	defer m.mu.Unlock()

	return append([]retryCall(nil), m.retried...)
}

func newTestWorker(
	t *testing.T,
	repo TaskRepository,
) (*Worker, *handler.Registry) {
	t.Helper()

	registry := handler.NewRegistry()
	w := New(1, repo, registry)

	return w, registry
}

func TestWorker_ProcessTask_Success(t *testing.T) {
	repo := &mockTaskRepository{}
	w, registry := newTestWorker(t, repo)

	var handlerCalled bool

	err := registry.Register("email", func(
		ctx context.Context,
		got task.Task,
	) error {
		handlerCalled = true

		if got.ID != "task-001" {
			t.Errorf("handler received task ID %q, want %q", got.ID, "task-001")
		}

		return nil
	})
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	taskToProcess := task.Task{
		ID:   "task-001",
		Type: "email",
	}

	w.processTask(context.Background(), taskToProcess)

	if !handlerCalled {
		t.Fatal("handler was not called")
	}

	got := repo.completedIDs()
	want := []string{"task-001"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("completed IDs = %v, want %v", got, want)
	}
}

func TestWorker_ProcessTask_HandlerError(t *testing.T) {
	repo := &mockTaskRepository{}
	w, registry := newTestWorker(t, repo)

	handlerErr := errors.New("email delivery failed")

	err := registry.Register("email", func(
		ctx context.Context,
		got task.Task,
	) error {
		return handlerErr
	})
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	w.processTask(context.Background(), task.Task{
		ID:   "task-002",
		Type: "email",
	})

	if got := repo.completedIDs(); len(got) != 0 {
		t.Errorf("completed IDs = %v, want no completed tasks", got)
	}

	gotFailed := repo.failedIDs()
	wantFailed := []string{"task-002"}
	if !reflect.DeepEqual(gotFailed, wantFailed) {
		t.Errorf("failed IDs = %v, want %v", gotFailed, wantFailed)
	}
}

func TestWorker_ProcessTask_HandlerNotFound(t *testing.T) {
	repo := &mockTaskRepository{}
	w, _ := newTestWorker(t, repo)

	w.processTask(context.Background(), task.Task{
		ID:   "task-003",
		Type: "unknown",
	})

	if got := repo.completedIDs(); len(got) != 0 {
		t.Errorf("completed IDs = %v, want no completed tasks", got)
	}

	gotFailed := repo.failedIDs()
	wantFailed := []string{"task-003"}
	if !reflect.DeepEqual(gotFailed, wantFailed) {
		t.Errorf("failed IDs = %v, want %v", gotFailed, wantFailed)
	}
}

func TestWorker_ProcessTask_FailError(t *testing.T) {
	repo := &mockTaskRepository{
		failErr: errors.New("database unavailable"),
	}
	w, registry := newTestWorker(t, repo)

	err := registry.Register("email", func(
		ctx context.Context,
		got task.Task,
	) error {
		return errors.New("email delivery failed")
	})
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	w.processTask(context.Background(), task.Task{
		ID:   "task-006",
		Type: "email",
	})

	if got := repo.completedIDs(); len(got) != 0 {
		t.Errorf("completed IDs = %v, want no completed tasks", got)
	}

	if got := repo.failedIDs(); len(got) != 0 {
		t.Errorf("failed IDs = %v, want no recorded failures", got)
	}
}

func TestWorker_ProcessTask_CompleteError(t *testing.T) {
	repo := &mockTaskRepository{
		completeErr: errors.New("database unavailable"),
	}
	w, registry := newTestWorker(t, repo)

	err := registry.Register("email", func(
		ctx context.Context,
		got task.Task,
	) error {
		return nil
	})
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	w.processTask(context.Background(), task.Task{
		ID:   "task-004",
		Type: "email",
	})

	if got := repo.completedIDs(); len(got) != 0 {
		t.Errorf("completed IDs = %v, want no recorded completions", got)
	}
}

func TestWorker_Start_CancelledContext(t *testing.T) {
	repo := &mockTaskRepository{}
	w, _ := newTestWorker(t, repo)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan struct{})

	go func() {
		defer close(done)
		w.Start(ctx)
	}()

	select {
	case <-done:
		// Worker exited as expected.
	case <-time.After(time.Second):
		t.Fatal("worker did not shut down after context cancellation")
	}
}

func TestWorker_Start_ClaimsAndProcessesTask(t *testing.T) {
	repo := &mockTaskRepository{
		tasks: []task.Task{
			{
				ID:   "task-005",
				Type: "email",
			},
		},
	}

	w, registry := newTestWorker(t, repo)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := registry.Register("email", func(
		ctx context.Context,
		got task.Task,
	) error {
		cancel()
		return nil
	})
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	done := make(chan struct{})

	go func() {
		defer close(done)
		w.Start(ctx)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not stop after processing the task")
	}

	got := repo.completedIDs()
	want := []string{"task-005"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("completed IDs = %v, want %v", got, want)
	}
}

func TestWorker_Start_ClaimsAndFailsTask(t *testing.T) {
	repo := &mockTaskRepository{
		tasks: []task.Task{
			{
				ID:   "task-007",
				Type: "email",
			},
		},
	}

	w, registry := newTestWorker(t, repo)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := registry.Register("email", func(
		ctx context.Context,
		got task.Task,
	) error {
		defer cancel()
		return errors.New("simulated failure")
	})
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	done := make(chan struct{})

	go func() {
		defer close(done)
		w.Start(ctx)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not stop after failing the task")
	}

	if got := repo.completedIDs(); len(got) != 0 {
		t.Errorf("completed IDs = %v, want no completed tasks", got)
	}

	gotFailed := repo.failedIDs()
	wantFailed := []string{"task-007"}

	if !reflect.DeepEqual(gotFailed, wantFailed) {
		t.Errorf("failed IDs = %v, want %v", gotFailed, wantFailed)
	}
}

// -----------------------------------------------------------------------------
// New Retry Specific Tests
// -----------------------------------------------------------------------------

func TestWorker_ProcessTask_RetryableError_SchedulesRetry(t *testing.T) {
	repo := &mockTaskRepository{}
	w, registry := newTestWorker(t, repo)

	w.WithRetryPolicy(task.RetryPolicy{
		MaxAttempts: 5,
		BaseDelay:   100 * time.Millisecond,
		MaxDelay:    1 * time.Second,
	})

	err := registry.Register("network.sync", func(ctx context.Context, got task.Task) error {
		return task.NewRetryableError(errors.New("transient 503"))
	})
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	before := time.Now()
	w.processTask(context.Background(), task.Task{
		ID:       "task-retry-001",
		Type:     "network.sync",
		Attempts: 1, // Attempt 1 of 5
	})

	if len(repo.completedIDs()) != 0 {
		t.Errorf("expected no completions, got %v", repo.completedIDs())
	}
	if len(repo.failedIDs()) != 0 {
		t.Errorf("expected no failures, got %v", repo.failedIDs())
	}

	retried := repo.retriedCalls()
	if len(retried) != 1 {
		t.Fatalf("expected 1 retry call, got %d", len(retried))
	}

	call := retried[0]
	if call.ID != "task-retry-001" {
		t.Errorf("retried task ID = %q, want task-retry-001", call.ID)
	}
	if call.LastError != "transient 503" {
		t.Errorf("retried LastError = %q, want 'transient 503'", call.LastError)
	}
	if call.AvailableAt.Before(before.Add(100 * time.Millisecond)) {
		t.Errorf("AvailableAt %v should be at least BaseDelay in the future from %v", call.AvailableAt, before)
	}
}

func TestWorker_ProcessTask_ExhaustedAttempts_MarksFailed(t *testing.T) {
	repo := &mockTaskRepository{}
	w, registry := newTestWorker(t, repo)

	w.WithRetryPolicy(task.RetryPolicy{
		MaxAttempts: 5,
		BaseDelay:   100 * time.Millisecond,
		MaxDelay:    1 * time.Second,
	})

	err := registry.Register("network.sync", func(ctx context.Context, got task.Task) error {
		return task.NewRetryableError(errors.New("repeated failure"))
	})
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	w.processTask(context.Background(), task.Task{
		ID:       "task-exhausted-001",
		Type:     "network.sync",
		Attempts: 5, // 5th attempt of 5 => exhausted!
	})

	if len(repo.retriedCalls()) != 0 {
		t.Errorf("expected no retries on exhausted attempts, got %v", repo.retriedCalls())
	}

	failed := repo.failedIDs()
	if len(failed) != 1 || failed[0] != "task-exhausted-001" {
		t.Errorf("failed IDs = %v, want ['task-exhausted-001']", failed)
	}
}

func TestWorker_ProcessTask_PermanentError_MarksFailedImmediately(t *testing.T) {
	repo := &mockTaskRepository{}
	w, registry := newTestWorker(t, repo)

	w.WithRetryPolicy(task.RetryPolicy{
		MaxAttempts: 5,
		BaseDelay:   100 * time.Millisecond,
		MaxDelay:    1 * time.Second,
	})

	err := registry.Register("billing.charge", func(ctx context.Context, got task.Task) error {
		return task.NewPermanentError(errors.New("invalid credit card number"))
	})
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	w.processTask(context.Background(), task.Task{
		ID:       "task-perm-001",
		Type:     "billing.charge",
		Attempts: 1, // Even on first attempt, permanent error fails immediately
	})

	if len(repo.retriedCalls()) != 0 {
		t.Errorf("expected no retries for permanent error, got %v", repo.retriedCalls())
	}

	failed := repo.failedIDs()
	if len(failed) != 1 || failed[0] != "task-perm-001" {
		t.Errorf("failed IDs = %v, want ['task-perm-001']", failed)
	}
}

func TestWorker_Start_DoesNotSleepOnScheduledRetries(t *testing.T) {
	// Verify that when task 1 is retried, the worker immediately processes task 2
	// without sleeping for the retry duration.
	repo := &mockTaskRepository{
		tasks: []task.Task{
			{
				ID:       "task-retry",
				Type:     "job.retry",
				Attempts: 0,
			},
			{
				ID:       "task-complete",
				Type:     "job.complete",
				Attempts: 0,
			},
		},
	}

	w, registry := newTestWorker(t, repo)
	// Set a very long backoff delay (10 seconds). The worker must NOT sleep for this!
	w.WithRetryPolicy(task.RetryPolicy{
		MaxAttempts: 5,
		BaseDelay:   10 * time.Second,
		MaxDelay:    30 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_ = registry.Register("job.retry", func(ctx context.Context, got task.Task) error {
		return task.NewRetryableError(errors.New("temporary error"))
	})

	secondTaskExecuted := make(chan struct{})
	_ = registry.Register("job.complete", func(ctx context.Context, got task.Task) error {
		close(secondTaskExecuted)
		cancel()
		return nil
	})

	go w.Start(ctx)

	select {
	case <-secondTaskExecuted:
		// Succeeded immediately without waiting 10s!
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not execute second task in time; worker might be sleeping on retry")
	}

	if len(repo.retriedCalls()) != 1 || repo.retriedCalls()[0].ID != "task-retry" {
		t.Errorf("retried calls = %v, want ['task-retry']", repo.retriedCalls())
	}
	if len(repo.completedIDs()) != 1 || repo.completedIDs()[0] != "task-complete" {
		t.Errorf("completed IDs = %v, want ['task-complete']", repo.completedIDs())
	}
}
