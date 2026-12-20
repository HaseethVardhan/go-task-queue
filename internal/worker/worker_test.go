package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/logging"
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
	renewCalls  int
	claimErr    error
	completeErr error
	failErr     error
	retryErr    error
	renewErr    error
	renewHook   func(ctx context.Context, id, workerID string, fencingToken int64, leaseDuration time.Duration) error
}

func (m *mockTaskRepository) findTaskLocked(id string) int {
	for i := range m.tasks {
		if m.tasks[i].ID == id {
			return i
		}
	}
	return -1
}

func (m *mockTaskRepository) ClaimNext(
	ctx context.Context,
	workerID string,
	leaseDuration time.Duration,
) (task.Task, bool, error) {
	if err := ctx.Err(); err != nil {
		return task.Task{}, false, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.claimErr != nil {
		return task.Task{}, false, m.claimErr
	}

	now := time.Now()
	if leaseDuration <= 0 {
		leaseDuration = task.DefaultLeaseDuration
	}

	// Fail expired processing tasks that already exhausted max attempts.
	for i := range m.tasks {
		t := &m.tasks[i]
		if t.Status == task.StatusProcessing &&
			t.LeaseExpiresAt != nil &&
			!t.LeaseExpiresAt.After(now) &&
			t.Attempts >= task.DefaultMaxAttempts {
			t.Status = task.StatusFailed
			t.WorkerID = nil
			t.LeaseExpiresAt = nil
			msg := "max attempts exhausted: lease expired"
			if t.LastError == nil {
				t.LastError = &msg
			}
			m.failed = append(m.failed, t.ID)
		}
	}

	for i := range m.tasks {
		t := &m.tasks[i]
		isReadyPending := (t.Status == "" || t.Status == task.StatusPending || t.Status == task.StatusRetryWait) &&
			(t.AvailableAt.IsZero() || !t.AvailableAt.After(now))
		isExpiredLease := t.Status == task.StatusProcessing &&
			t.LeaseExpiresAt != nil &&
			!t.LeaseExpiresAt.After(now) &&
			t.Attempts < task.DefaultMaxAttempts

		if !isReadyPending && !isExpiredLease {
			continue
		}

		t.Attempts++
		t.LastAttemptAt = &now
		t.Status = task.StatusProcessing
		wid := workerID
		t.WorkerID = &wid
		exp := now.Add(leaseDuration)
		t.LeaseExpiresAt = &exp
		t.FencingToken++

		return *t, true, nil
	}

	return task.Task{}, false, nil
}

func (m *mockTaskRepository) RenewLease(
	ctx context.Context,
	id string,
	workerID string,
	fencingToken int64,
	leaseDuration time.Duration,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	hook := m.renewHook
	m.renewCalls++
	if m.renewErr != nil {
		err := m.renewErr
		m.mu.Unlock()
		return err
	}
	m.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, id, workerID, fencingToken, leaseDuration); err != nil {
			return err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	idx := m.findTaskLocked(id)
	if idx == -1 {
		return nil
	}

	now := time.Now()
	t := &m.tasks[idx]
	if t.Status != task.StatusProcessing ||
		t.WorkerID == nil ||
		*t.WorkerID != workerID ||
		t.FencingToken != fencingToken ||
		t.LeaseExpiresAt == nil ||
		!t.LeaseExpiresAt.After(now) {
		return fmt.Errorf("renew lease for task %q: %w", id, task.ErrLeaseLost)
	}

	if leaseDuration <= 0 {
		leaseDuration = task.DefaultLeaseDuration
	}
	exp := now.Add(leaseDuration)
	t.LeaseExpiresAt = &exp
	return nil
}

func (m *mockTaskRepository) Complete(
	ctx context.Context,
	id string,
	workerID string,
	fencingToken int64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.completeErr != nil {
		return m.completeErr
	}

	if idx := m.findTaskLocked(id); idx != -1 {
		t := &m.tasks[idx]
		if t.Status != task.StatusProcessing ||
			t.WorkerID == nil ||
			*t.WorkerID != workerID ||
			t.FencingToken != fencingToken {
			return fmt.Errorf("complete task %q: %w", id, task.ErrLeaseLost)
		}
		t.Status = task.StatusCompleted
		t.LastError = nil
		t.WorkerID = nil
		t.LeaseExpiresAt = nil
	}

	m.completed = append(m.completed, id)
	return nil
}

func (m *mockTaskRepository) Fail(
	ctx context.Context,
	id string,
	workerID string,
	fencingToken int64,
	lastError ...string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.failErr != nil {
		return m.failErr
	}

	if idx := m.findTaskLocked(id); idx != -1 {
		t := &m.tasks[idx]
		if t.Status != task.StatusProcessing ||
			t.WorkerID == nil ||
			*t.WorkerID != workerID ||
			t.FencingToken != fencingToken {
			return fmt.Errorf("fail task %q: %w", id, task.ErrLeaseLost)
		}
		t.Status = task.StatusFailed
		t.WorkerID = nil
		t.LeaseExpiresAt = nil
		if len(lastError) > 0 && lastError[0] != "" {
			msg := lastError[0]
			t.LastError = &msg
		}
	}

	m.failed = append(m.failed, id)
	return nil
}

func (m *mockTaskRepository) ScheduleRetry(
	ctx context.Context,
	id string,
	workerID string,
	fencingToken int64,
	availableAt time.Time,
	lastError string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.retryErr != nil {
		return m.retryErr
	}

	if idx := m.findTaskLocked(id); idx != -1 {
		t := &m.tasks[idx]
		if t.Status != task.StatusProcessing ||
			t.WorkerID == nil ||
			*t.WorkerID != workerID ||
			t.FencingToken != fencingToken {
			return fmt.Errorf("schedule retry task %q: %w", id, task.ErrLeaseLost)
		}
		t.Status = task.StatusRetryWait
		t.AvailableAt = availableAt
		t.WorkerID = nil
		t.LeaseExpiresAt = nil
		if lastError != "" {
			msg := lastError
			t.LastError = &msg
		}
	}

	m.retried = append(m.retried, retryCall{
		ID:          id,
		AvailableAt: availableAt,
		LastError:   lastError,
	})
	return nil
}

func (m *mockTaskRepository) renewCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.renewCalls
}

func (m *mockTaskRepository) taskByID(id string) (task.Task, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	idx := m.findTaskLocked(id)
	if idx == -1 {
		return task.Task{}, false
	}
	return m.tasks[idx], true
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

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Start(ctx)
	}()

	select {
	case <-secondTaskExecuted:
		// Succeeded immediately without waiting 10s!
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not execute second task in time; worker might be sleeping on retry")
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not shut down in time")
	}

	if len(repo.retriedCalls()) != 1 || repo.retriedCalls()[0].ID != "task-retry" {
		t.Errorf("retried calls = %v, want ['task-retry']", repo.retriedCalls())
	}
	if len(repo.completedIDs()) != 1 || repo.completedIDs()[0] != "task-complete" {
		t.Errorf("completed IDs = %v, want ['task-complete']", repo.completedIDs())
	}
}

func TestWorker_Heartbeat_RenewsLeaseForLongRunningTask(t *testing.T) {
	repo := &mockTaskRepository{
		tasks: []task.Task{
			{ID: "task-hb-001", Type: "long.job"},
		},
	}

	w, registry := newTestWorker(t, repo)
	w.WithWorkerID("worker-hb").WithLeaseConfig(90*time.Millisecond, 25*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_ = registry.Register("long.job", func(ctx context.Context, got task.Task) error {
		defer cancel()
		timer := time.NewTimer(160 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Start(ctx)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not finish long task in time")
	}

	if got := repo.renewCount(); got < 2 {
		t.Errorf("expected at least 2 heartbeat renewals, got %d", got)
	}
	if got := repo.completedIDs(); !reflect.DeepEqual(got, []string{"task-hb-001"}) {
		t.Errorf("completed IDs = %v, want ['task-hb-001']", got)
	}
}

func TestWorker_DelayedHeartbeat_WithinLeaseAndExpired(t *testing.T) {
	t.Run("delayed heartbeat before lease expiry keeps lease alive", func(t *testing.T) {
		var delayedOnce atomic.Bool
		repo := &mockTaskRepository{
			tasks: []task.Task{
				{ID: "task-delay-ok", Type: "slow.job"},
			},
			renewHook: func(ctx context.Context, id, workerID string, fencingToken int64, leaseDuration time.Duration) error {
				if delayedOnce.CompareAndSwap(false, true) {
					time.Sleep(40 * time.Millisecond)
				}
				return nil
			},
		}

		w, registry := newTestWorker(t, repo)
		w.WithWorkerID("worker-delay").WithLeaseConfig(200*time.Millisecond, 30*time.Millisecond)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		_ = registry.Register("slow.job", func(ctx context.Context, got task.Task) error {
			defer cancel()
			time.Sleep(220 * time.Millisecond)
			return ctx.Err()
		})

		done := make(chan struct{})
		go func() {
			defer close(done)
			w.Start(ctx)
		}()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("worker did not finish in time")
		}

		if got := repo.completedIDs(); !reflect.DeepEqual(got, []string{"task-delay-ok"}) {
			t.Errorf("completed IDs = %v, want ['task-delay-ok']", got)
		}
	})

	t.Run("expired lease on heartbeat cancels task context and skips finalization", func(t *testing.T) {
		repo := &mockTaskRepository{
			renewErr: task.ErrLeaseLost,
		}

		w, registry := newTestWorker(t, repo)
		w.WithWorkerID("worker-expired").WithLeaseConfig(60*time.Millisecond, 20*time.Millisecond)

		var cancelledByLeaseLoss atomic.Bool
		_ = registry.Register("slow.job", func(ctx context.Context, got task.Task) error {
			select {
			case <-ctx.Done():
				cancelledByLeaseLoss.Store(true)
				return ctx.Err()
			case <-time.After(time.Second):
				return nil
			}
		})

		wid := "worker-expired"
		exp := time.Now().Add(60 * time.Millisecond)
		w.processTask(context.Background(), task.Task{
			ID:             "task-lease-lost",
			Type:           "slow.job",
			Status:         task.StatusProcessing,
			Attempts:       1,
			WorkerID:       &wid,
			LeaseExpiresAt: &exp,
			FencingToken:   1,
		})

		if !cancelledByLeaseLoss.Load() {
			t.Fatal("expected handler context to be cancelled when heartbeat detected lease loss")
		}
		if got := repo.completedIDs(); len(got) != 0 {
			t.Errorf("expected no completed calls after lease loss, got %v", got)
		}
		if got := repo.failedIDs(); len(got) != 0 {
			t.Errorf("expected no fail calls after lease loss, got %v", got)
		}
	})
}

func TestWorker_CrashRecovery_AndOldWorkerCompletionRejected(t *testing.T) {
	repo := &mockTaskRepository{
		tasks: []task.Task{
			{ID: "task-recover-001", Type: "email"},
		},
	}

	claimed, ok, err := repo.ClaimNext(context.Background(), "worker-crashed", 50*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("ClaimNext() error=%v ok=%v", err, ok)
	}

	wOld, regOld := newTestWorker(t, repo)
	wOld.WithWorkerID("worker-crashed").WithLeaseConfig(50*time.Millisecond, 10*time.Second)

	oldStarted := make(chan struct{})
	oldRelease := make(chan struct{})
	_ = regOld.Register("email", func(ctx context.Context, got task.Task) error {
		close(oldStarted)
		<-oldRelease
		return nil
	})

	oldDone := make(chan struct{})
	go func() {
		defer close(oldDone)
		wOld.processTask(context.Background(), claimed)
	}()

	<-oldStarted
	time.Sleep(80 * time.Millisecond) // Let worker-crashed's lease expire.

	// Recovery worker claims and completes the expired task.
	wNew, regNew := newTestWorker(t, repo)
	wNew.WithWorkerID("worker-recovery").WithLeaseConfig(time.Second, 200*time.Millisecond)

	ctxNew, cancelNew := context.WithCancel(context.Background())
	defer cancelNew()

	var recoveryAttempts int
	var recoveryToken int64
	_ = regNew.Register("email", func(ctx context.Context, got task.Task) error {
		recoveryAttempts = got.Attempts
		recoveryToken = got.FencingToken
		cancelNew()
		return nil
	})

	newDone := make(chan struct{})
	go func() {
		defer close(newDone)
		wNew.Start(ctxNew)
	}()

	select {
	case <-newDone:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery worker did not complete task in time")
	}

	// Unblock old worker; its completion attempt with stale token=1 must be rejected.
	close(oldRelease)
	<-oldDone

	if recoveryAttempts != 2 {
		t.Errorf("recoveryAttempts = %d, want 2", recoveryAttempts)
	}
	if recoveryToken != 2 {
		t.Errorf("recoveryToken = %d, want 2", recoveryToken)
	}
	if got := repo.completedIDs(); !reflect.DeepEqual(got, []string{"task-recover-001"}) {
		t.Errorf("completed IDs = %v, want single completion ['task-recover-001']", got)
	}
	stored, found := repo.taskByID("task-recover-001")
	if !found || stored.Status != task.StatusCompleted || stored.FencingToken != 2 {
		t.Errorf("stored task = %+v, want completed with fencing_token=2", stored)
	}
}

func TestWorker_ConcurrentRecovery_OnlyOneWorkerRecovers(t *testing.T) {
	const numTasks = 6
	const numRecoveryWorkers = 4

	repo := &mockTaskRepository{}
	for i := 0; i < numTasks; i++ {
		repo.tasks = append(repo.tasks, task.Task{
			ID:   fmt.Sprintf("task-conc-rec-%02d", i),
			Type: "work",
		})
	}

	// Simulate crashed worker claiming all tasks with a short lease.
	for i := 0; i < numTasks; i++ {
		if _, ok, err := repo.ClaimNext(context.Background(), "crashed-worker", 40*time.Millisecond); err != nil || !ok {
			t.Fatalf("initial claim %d failed: ok=%v err=%v", i, ok, err)
		}
	}

	time.Sleep(70 * time.Millisecond)

	var execMu sync.Mutex
	execCount := make(map[string]int)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	for i := 1; i <= numRecoveryWorkers; i++ {
		reg := handler.NewRegistry()
		_ = reg.Register("work", func(ctx context.Context, got task.Task) error {
			execMu.Lock()
			execCount[got.ID]++
			execMu.Unlock()
			return nil
		})

		w := New(i, repo, reg).
			WithWorkerID(fmt.Sprintf("recovery-%d", i)).
			WithLeaseConfig(time.Second, 200*time.Millisecond)

		wg.Add(1)
		go func(worker *Worker) {
			defer wg.Done()
			worker.Start(ctx)
		}(w)
	}

	deadline := time.Now().Add(3 * time.Second)
	for len(repo.completedIDs()) < numTasks {
		if time.Now().After(deadline) {
			cancel()
			wg.Wait()
			t.Fatalf("concurrent recovery did not complete all %d tasks in time (completed=%d)", numTasks, len(repo.completedIDs()))
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent recovery workers did not shut down in time")
	}

	for i := 0; i < numTasks; i++ {
		id := fmt.Sprintf("task-conc-rec-%02d", i)
		if execCount[id] != 1 {
			t.Errorf("task %s executed %d times during recovery, want 1", id, execCount[id])
		}
		stored, _ := repo.taskByID(id)
		if stored.Status != task.StatusCompleted {
			t.Errorf("task %s status = %q, want completed", id, stored.Status)
		}
		if stored.Attempts != 2 || stored.FencingToken != 2 {
			t.Errorf("task %s attempts=%d token=%d, want 2/2", id, stored.Attempts, stored.FencingToken)
		}
	}
}

func TestWorker_CrashRecovery_ExhaustsMaxAttempts(t *testing.T) {
	pastExpiry := time.Now().Add(-10 * time.Millisecond)
	oldWorker := "crashed-worker-5"
	repo := &mockTaskRepository{
		tasks: []task.Task{
			{
				ID:             "task-exhausted-crash",
				Type:           "work",
				Status:         task.StatusProcessing,
				Attempts:       task.DefaultMaxAttempts,
				WorkerID:       &oldWorker,
				LeaseExpiresAt: &pastExpiry,
				FencingToken:   5,
			},
			{
				ID:   "task-next-healthy",
				Type: "work",
			},
		},
	}

	w, registry := newTestWorker(t, repo)
	w.WithWorkerID("healthy-worker").WithLeaseConfig(time.Second, 200*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var executed []string
	_ = registry.Register("work", func(ctx context.Context, got task.Task) error {
		executed = append(executed, got.ID)
		cancel()
		return nil
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Start(ctx)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not finish in time")
	}

	if !reflect.DeepEqual(executed, []string{"task-next-healthy"}) {
		t.Errorf("executed = %v, want only ['task-next-healthy']", executed)
	}
	exhausted, _ := repo.taskByID("task-exhausted-crash")
	if exhausted.Status != task.StatusFailed {
		t.Errorf("exhausted task status = %q, want %q", exhausted.Status, task.StatusFailed)
	}
	if got := repo.failedIDs(); !reflect.DeepEqual(got, []string{"task-exhausted-crash"}) {
		t.Errorf("failed IDs = %v, want ['task-exhausted-crash']", got)
	}
}

func TestWorker_GracefulShutdown_CompletesInFlightAndStopsClaiming(t *testing.T) {
	repo := &mockTaskRepository{
		tasks: []task.Task{
			{ID: "task-inflight", Type: "work"},
			{ID: "task-queued", Type: "work"},
		},
	}

	w, registry := newTestWorker(t, repo)
	w.WithWorkerID("worker-graceful").
		WithLeaseConfig(200*time.Millisecond, 25*time.Millisecond).
		WithShutdownTimeout(500 * time.Millisecond)

	started := make(chan struct{})
	var executed []string
	var execMu sync.Mutex

	_ = registry.Register("work", func(ctx context.Context, got task.Task) error {
		execMu.Lock()
		executed = append(executed, got.ID)
		execMu.Unlock()

		close(started)
		// Keep running past shutdown signal, long enough for heartbeats during drain.
		timer := time.NewTimer(80 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Start(ctx)
	}()

	<-started
	renewsBeforeShutdown := repo.renewCount()
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not finish graceful shutdown in time")
	}

	execMu.Lock()
	gotExecuted := append([]string(nil), executed...)
	execMu.Unlock()

	if !reflect.DeepEqual(gotExecuted, []string{"task-inflight"}) {
		t.Errorf("executed = %v, want only ['task-inflight']", gotExecuted)
	}
	if repo.renewCount() <= renewsBeforeShutdown {
		t.Errorf("expected heartbeat renewals to continue during graceful shutdown (before=%d, after=%d)", renewsBeforeShutdown, repo.renewCount())
	}
	if got := repo.completedIDs(); !reflect.DeepEqual(got, []string{"task-inflight"}) {
		t.Errorf("completed IDs = %v, want ['task-inflight']", got)
	}
	queued, _ := repo.taskByID("task-queued")
	if queued.Status != "" && queued.Status != task.StatusPending {
		t.Errorf("queued task status = %q, want pending/unclaimed", queued.Status)
	}
}

func TestWorker_GracefulShutdown_TimeoutCancelsTaskAndPreservesLeaseForRecovery(t *testing.T) {
	repo := &mockTaskRepository{
		tasks: []task.Task{
			{ID: "task-slow-shutdown", Type: "slow.work"},
		},
	}

	w, registry := newTestWorker(t, repo)
	w.WithWorkerID("worker-slow").
		WithLeaseConfig(180*time.Millisecond, 25*time.Millisecond).
		WithShutdownTimeout(70 * time.Millisecond)

	started := make(chan struct{})
	var taskCancelled atomic.Bool

	_ = registry.Register("slow.work", func(ctx context.Context, got task.Task) error {
		close(started)
		<-ctx.Done()
		taskCancelled.Store(true)
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Start(ctx)
	}()

	<-started
	shutdownAt := time.Now()
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not exit after shutdown timeout")
	}

	elapsed := time.Since(shutdownAt)
	if elapsed < 50*time.Millisecond {
		t.Errorf("worker exited too early (%v); should have waited for shutdown timeout", elapsed)
	}
	if !taskCancelled.Load() {
		t.Fatal("expected task context to be cancelled when shutdown timeout expired")
	}
	if got := repo.completedIDs(); len(got) != 0 {
		t.Errorf("expected no completed tasks on shutdown timeout, got %v", got)
	}
	if got := repo.failedIDs(); len(got) != 0 {
		t.Errorf("expected no failed tasks on shutdown timeout, got %v", got)
	}
	if got := repo.retriedCalls(); len(got) != 0 {
		t.Errorf("expected no scheduled retries on shutdown timeout, got %v", got)
	}

	stored, found := repo.taskByID("task-slow-shutdown")
	if !found {
		t.Fatal("task not found in repo")
	}
	if stored.Status != task.StatusProcessing || stored.WorkerID == nil || *stored.WorkerID != "worker-slow" || stored.LeaseExpiresAt == nil {
		t.Fatalf("expected task to remain in processing with lease intact, got %+v", stored)
	}

	// Wait for lease to expire and verify a recovery worker can reclaim and complete it.
	time.Sleep(150 * time.Millisecond)

	wRec, regRec := newTestWorker(t, repo)
	wRec.WithWorkerID("worker-recovery").WithLeaseConfig(time.Second, 200*time.Millisecond)
	recCtx, recCancel := context.WithCancel(context.Background())
	defer recCancel()

	_ = regRec.Register("slow.work", func(ctx context.Context, got task.Task) error {
		recCancel()
		return nil
	})

	recDone := make(chan struct{})
	go func() {
		defer close(recDone)
		wRec.Start(recCtx)
	}()

	select {
	case <-recDone:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery worker did not complete recovered task in time")
	}

	if got := repo.completedIDs(); !reflect.DeepEqual(got, []string{"task-slow-shutdown"}) {
		t.Errorf("completed IDs after recovery = %v, want ['task-slow-shutdown']", got)
	}
}

func TestWorker_GracefulShutdown_NonCooperativeHandlerExitsAfterGracePeriod(t *testing.T) {
	repo := &mockTaskRepository{
		tasks: []task.Task{
			{ID: "task-stuck", Type: "stuck.work"},
		},
	}

	w, registry := newTestWorker(t, repo)
	w.WithWorkerID("worker-stuck").
		WithLeaseConfig(time.Second, 200*time.Millisecond).
		WithShutdownTimeout(40 * time.Millisecond)

	started := make(chan struct{})
	unblock := make(chan struct{})
	t.Cleanup(func() {
		close(unblock)
	})

	_ = registry.Register("stuck.work", func(ctx context.Context, got task.Task) error {
		close(started)
		<-unblock // Ignores ctx.Done()
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Start(ctx)
	}()

	<-started
	cancel()

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("worker hung waiting for non-cooperative handler after shutdown timeout")
	}

	stored, _ := repo.taskByID("task-stuck")
	if stored.Status != task.StatusProcessing {
		t.Errorf("task status = %q, want %q (lease preserved for recovery)", stored.Status, task.StatusProcessing)
	}
	if got := repo.completedIDs(); len(got) != 0 {
		t.Errorf("expected no completions for timed-out task, got %v", got)
	}
}

func TestWorker_ProcessTask_PermanentError_BypassesCustomIsRetryable(t *testing.T) {
	repo := &mockTaskRepository{}
	w, registry := newTestWorker(t, repo)

	w.WithRetryPolicy(task.RetryPolicy{
		MaxAttempts: 5,
		BaseDelay:   10 * time.Millisecond,
		MaxDelay:    50 * time.Millisecond,
		IsRetryable: func(err error) bool {
			return true
		},
	})

	if err := registry.Register("billing.charge", func(ctx context.Context, got task.Task) error {
		return task.NewPermanentError(errors.New("card revoked"))
	}); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	w.processTask(context.Background(), task.Task{
		ID:       "task-perm-custom-policy",
		Type:     "billing.charge",
		Attempts: 1,
	})

	if len(repo.retriedCalls()) != 0 {
		t.Errorf("expected no retries for permanent error, got %v", repo.retriedCalls())
	}
	failed := repo.failedIDs()
	if len(failed) != 1 || failed[0] != "task-perm-custom-policy" {
		t.Errorf("failed IDs = %v, want ['task-perm-custom-policy']", failed)
	}
}

type mockWorkerMetrics struct {
	mu          sync.Mutex
	completed   []string
	failed      []string
	retried     []string
	durations   []time.Duration
	busyCurrent int
	busyMax     int
}

func (m *mockWorkerMetrics) TaskCompleted(taskType string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.completed = append(m.completed, taskType)
}

func (m *mockWorkerMetrics) TaskFailed(taskType string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed = append(m.failed, taskType)
}

func (m *mockWorkerMetrics) TaskRetried(taskType string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retried = append(m.retried, taskType)
}

func (m *mockWorkerMetrics) ObserveTaskDuration(taskType string, duration time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.durations = append(m.durations, duration)
}

func (m *mockWorkerMetrics) WorkerBusyInc() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.busyCurrent++
	if m.busyCurrent > m.busyMax {
		m.busyMax = m.busyCurrent
	}
}

func (m *mockWorkerMetrics) WorkerBusyDec() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.busyCurrent--
}

func TestWorker_Metrics_CompletionRetryFailureAndPanicCleanup(t *testing.T) {
	t.Run("success records completion, duration, and busy gauge", func(t *testing.T) {
		repo := &mockTaskRepository{}
		m := &mockWorkerMetrics{}
		w, reg := newTestWorker(t, repo)
		w.WithMetrics(m)

		var busyDuringHandler int
		_ = reg.Register("email.send", func(ctx context.Context, got task.Task) error {
			m.mu.Lock()
			busyDuringHandler = m.busyCurrent
			m.mu.Unlock()
			return nil
		})

		w.processTask(context.Background(), task.Task{ID: "t-ok", Type: "email.send"})

		if busyDuringHandler != 1 || m.busyCurrent != 0 || m.busyMax != 1 {
			t.Errorf("busy during=%d current=%d max=%d, want 1/0/1", busyDuringHandler, m.busyCurrent, m.busyMax)
		}
		if !reflect.DeepEqual(m.completed, []string{"email.send"}) {
			t.Errorf("completed = %v, want ['email.send']", m.completed)
		}
		if len(m.durations) != 1 {
			t.Errorf("durations count = %d, want 1", len(m.durations))
		}
	})

	t.Run("retryable error records retry and duration", func(t *testing.T) {
		repo := &mockTaskRepository{}
		m := &mockWorkerMetrics{}
		w, reg := newTestWorker(t, repo)
		w.WithMetrics(m)

		_ = reg.Register("email.send", func(ctx context.Context, got task.Task) error {
			return task.NewRetryableError(errors.New("temporary"))
		})

		w.processTask(context.Background(), task.Task{ID: "t-retry", Type: "email.send", Attempts: 1})

		if m.busyCurrent != 0 {
			t.Errorf("busyCurrent = %d, want 0", m.busyCurrent)
		}
		if !reflect.DeepEqual(m.retried, []string{"email.send"}) {
			t.Errorf("retried = %v, want ['email.send']", m.retried)
		}
		if len(m.failed) != 0 || len(m.completed) != 0 {
			t.Errorf("unexpected failed=%v completed=%v", m.failed, m.completed)
		}
		if len(m.durations) != 1 {
			t.Errorf("durations count = %d, want 1", len(m.durations))
		}
	})

	t.Run("handler panic recovers, marks failed, observes duration, and decrements busy", func(t *testing.T) {
		repo := &mockTaskRepository{}
		m := &mockWorkerMetrics{}
		w, reg := newTestWorker(t, repo)
		w.WithMetrics(m)

		_ = reg.Register("panic.job", func(ctx context.Context, got task.Task) error {
			panic("unexpected nil pointer")
		})

		w.processTask(context.Background(), task.Task{ID: "t-panic", Type: "panic.job", Attempts: 1})

		if m.busyCurrent != 0 {
			t.Errorf("busyCurrent = %d, want 0 after panic", m.busyCurrent)
		}
		if !reflect.DeepEqual(m.failed, []string{"panic.job"}) {
			t.Errorf("failed = %v, want ['panic.job']", m.failed)
		}
		if !reflect.DeepEqual(repo.failedIDs(), []string{"t-panic"}) {
			t.Errorf("repo failedIDs = %v, want ['t-panic']", repo.failedIDs())
		}
		if len(m.durations) != 1 {
			t.Errorf("durations count = %d, want 1", len(m.durations))
		}
	})

	t.Run("db error on finalization does not increment outcome counters", func(t *testing.T) {
		repo := &mockTaskRepository{
			completeErr: errors.New("db down"),
			failErr:     errors.New("db down"),
			retryErr:    errors.New("db down"),
		}
		m := &mockWorkerMetrics{}
		w, reg := newTestWorker(t, repo)
		w.WithMetrics(m)

		_ = reg.Register("ok.job", func(ctx context.Context, got task.Task) error { return nil })
		_ = reg.Register("fail.job", func(ctx context.Context, got task.Task) error { return errors.New("boom") })
		_ = reg.Register("retry.job", func(ctx context.Context, got task.Task) error { return task.NewRetryableError(errors.New("tmp")) })

		w.processTask(context.Background(), task.Task{ID: "1", Type: "ok.job"})
		w.processTask(context.Background(), task.Task{ID: "2", Type: "fail.job"})
		w.processTask(context.Background(), task.Task{ID: "3", Type: "retry.job", Attempts: 1})
		w.processTask(context.Background(), task.Task{ID: "4", Type: "missing.job"})

		if len(m.completed) != 0 || len(m.failed) != 0 || len(m.retried) != 0 {
			t.Errorf("expected zero outcome counters when DB fails, got completed=%v failed=%v retried=%v", m.completed, m.failed, m.retried)
		}
		if m.busyCurrent != 0 {
			t.Errorf("busyCurrent = %d, want 0", m.busyCurrent)
		}
		if len(m.durations) != 3 {
			t.Errorf("durations count = %d, want 3 (only executed handlers)", len(m.durations))
		}
	})
}

func parseLogLines(t *testing.T, raw string) []map[string]any {
	t.Helper()
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	lines := strings.Split(trimmed, "\n")
	entries := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("unmarshal log line %q: %v", line, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func TestWorker_StructuredLogging(t *testing.T) {
	t.Run("success logs execution started and completed", func(t *testing.T) {
		var buf bytes.Buffer
		repo := &mockTaskRepository{}
		w, reg := newTestWorker(t, repo)
		w.WithWorkerID("worker-log-ok").WithLogger(logging.New(&buf))

		_ = reg.Register("email.send", func(ctx context.Context, got task.Task) error {
			return nil
		})

		w.processTask(context.Background(), task.Task{
			ID:       "task-ok-1",
			Type:     "email.send",
			Attempts: 2,
		})

		entries := parseLogLines(t, buf.String())
		if len(entries) != 2 {
			t.Fatalf("expected 2 log entries, got %d:\n%s", len(entries), buf.String())
		}

		start := entries[0]
		if start["level"] != "INFO" || start["msg"] != "Task execution started" {
			t.Errorf("start log = %+v", start)
		}
		if start[logging.FieldTaskID] != "task-ok-1" ||
			start[logging.FieldTaskType] != "email.send" ||
			start[logging.FieldWorkerID] != "worker-log-ok" ||
			start[logging.FieldAttempt] != float64(2) {
			t.Errorf("unexpected start fields: %+v", start)
		}

		done := entries[1]
		if done["level"] != "INFO" || done["msg"] != "Task execution completed" {
			t.Errorf("done log = %+v", done)
		}
		if done[logging.FieldTaskID] != "task-ok-1" ||
			done[logging.FieldTaskType] != "email.send" ||
			done[logging.FieldWorkerID] != "worker-log-ok" ||
			done[logging.FieldAttempt] != float64(2) {
			t.Errorf("unexpected completed fields: %+v", done)
		}
		if _, ok := done[logging.FieldDurationMs]; !ok {
			t.Errorf("expected duration_ms on completed log: %+v", done)
		}
	})

	t.Run("retryable error logs execution failed and retry scheduled at WARN", func(t *testing.T) {
		var buf bytes.Buffer
		repo := &mockTaskRepository{}
		w, reg := newTestWorker(t, repo)
		w.WithWorkerID("worker-log-retry").
			WithLogger(logging.New(&buf)).
			WithRetryPolicy(task.RetryPolicy{
				MaxAttempts: 5,
				BaseDelay:   10 * time.Millisecond,
				MaxDelay:    50 * time.Millisecond,
			})

		_ = reg.Register("network.sync", func(ctx context.Context, got task.Task) error {
			return task.NewRetryableError(errors.New("upstream timeout"))
		})

		w.processTask(context.Background(), task.Task{
			ID:       "task-retry-1",
			Type:     "network.sync",
			Attempts: 1,
		})

		entries := parseLogLines(t, buf.String())
		if len(entries) != 3 {
			t.Fatalf("expected 3 log entries, got %d:\n%s", len(entries), buf.String())
		}

		if entries[0]["msg"] != "Task execution started" {
			t.Errorf("entry 0 = %+v", entries[0])
		}

		failed := entries[1]
		if failed["level"] != "WARN" || failed["msg"] != "Task execution failed" {
			t.Errorf("entry 1 = %+v", failed)
		}
		if failed[logging.FieldError] != "upstream timeout" || failed[logging.FieldAttempt] != float64(1) {
			t.Errorf("unexpected failed fields: %+v", failed)
		}
		if _, ok := failed[logging.FieldDurationMs]; !ok {
			t.Errorf("expected duration_ms on failed log: %+v", failed)
		}

		retried := entries[2]
		if retried["level"] != "WARN" || retried["msg"] != "Retry scheduled" {
			t.Errorf("entry 2 = %+v", retried)
		}
		if retried[logging.FieldTaskID] != "task-retry-1" ||
			retried[logging.FieldTaskType] != "network.sync" ||
			retried[logging.FieldWorkerID] != "worker-log-retry" ||
			retried[logging.FieldAttempt] != float64(1) ||
			retried[logging.FieldError] != "upstream timeout" {
			t.Errorf("unexpected retry scheduled fields: %+v", retried)
		}
	})

	t.Run("permanent error logs execution failed WARN and permanently failed ERROR", func(t *testing.T) {
		var buf bytes.Buffer
		repo := &mockTaskRepository{}
		w, reg := newTestWorker(t, repo)
		w.WithWorkerID("worker-log-perm").WithLogger(logging.New(&buf))

		_ = reg.Register("billing.charge", func(ctx context.Context, got task.Task) error {
			return task.NewPermanentError(errors.New("invalid card"))
		})

		w.processTask(context.Background(), task.Task{
			ID:       "task-perm-1",
			Type:     "billing.charge",
			Attempts: 1,
		})

		entries := parseLogLines(t, buf.String())
		if len(entries) != 3 {
			t.Fatalf("expected 3 log entries, got %d:\n%s", len(entries), buf.String())
		}
		if entries[1]["level"] != "WARN" || entries[1]["msg"] != "Task execution failed" {
			t.Errorf("entry 1 = %+v", entries[1])
		}
		perm := entries[2]
		if perm["level"] != "ERROR" || perm["msg"] != "Task permanently failed" {
			t.Errorf("entry 2 = %+v", perm)
		}
		if perm[logging.FieldTaskID] != "task-perm-1" ||
			perm[logging.FieldTaskType] != "billing.charge" ||
			perm[logging.FieldWorkerID] != "worker-log-perm" ||
			perm[logging.FieldAttempt] != float64(1) ||
			perm[logging.FieldError] != "invalid card" {
			t.Errorf("unexpected permanent failure fields: %+v", perm)
		}
	})

	t.Run("exhausted retryable error logs execution failed WARN and permanently failed ERROR", func(t *testing.T) {
		var buf bytes.Buffer
		repo := &mockTaskRepository{}
		w, reg := newTestWorker(t, repo)
		w.WithWorkerID("worker-log-exhaust").
			WithLogger(logging.New(&buf)).
			WithRetryPolicy(task.RetryPolicy{
				MaxAttempts: 3,
				BaseDelay:   10 * time.Millisecond,
				MaxDelay:    50 * time.Millisecond,
			})

		_ = reg.Register("network.sync", func(ctx context.Context, got task.Task) error {
			return task.NewRetryableError(errors.New("still failing"))
		})

		w.processTask(context.Background(), task.Task{
			ID:       "task-exhaust-1",
			Type:     "network.sync",
			Attempts: 3,
		})

		entries := parseLogLines(t, buf.String())
		if len(entries) != 3 {
			t.Fatalf("expected 3 log entries, got %d:\n%s", len(entries), buf.String())
		}
		if entries[1]["level"] != "WARN" || entries[1]["msg"] != "Task execution failed" {
			t.Errorf("entry 1 = %+v", entries[1])
		}
		perm := entries[2]
		if perm["level"] != "ERROR" || perm["msg"] != "Task permanently failed" {
			t.Errorf("entry 2 = %+v", perm)
		}
		if perm[logging.FieldAttempt] != float64(3) || perm[logging.FieldError] != "still failing" {
			t.Errorf("unexpected exhausted failure fields: %+v", perm)
		}
	})

	t.Run("unregistered handler logs execution started INFO and permanently failed ERROR", func(t *testing.T) {
		var buf bytes.Buffer
		repo := &mockTaskRepository{}
		w, _ := newTestWorker(t, repo)
		w.WithWorkerID("worker-log-missing").WithLogger(logging.New(&buf))

		w.processTask(context.Background(), task.Task{
			ID:       "task-missing-1",
			Type:     "unknown.job",
			Attempts: 1,
		})

		entries := parseLogLines(t, buf.String())
		if len(entries) != 2 {
			t.Fatalf("expected 2 log entries, got %d:\n%s", len(entries), buf.String())
		}
		if entries[0]["level"] != "INFO" || entries[0]["msg"] != "Task execution started" {
			t.Errorf("entry 0 = %+v", entries[0])
		}
		if entries[1]["level"] != "ERROR" || entries[1]["msg"] != "Task permanently failed" {
			t.Errorf("entry 1 = %+v", entries[1])
		}
		if entries[1][logging.FieldTaskID] != "task-missing-1" ||
			entries[1][logging.FieldTaskType] != "unknown.job" ||
			entries[1][logging.FieldWorkerID] != "worker-log-missing" ||
			entries[1][logging.FieldAttempt] != float64(1) {
			t.Errorf("unexpected unregistered handler failure fields: %+v", entries[1])
		}
	})

	t.Run("repo failure suppresses outcome logs and idle start/stop emits no logs", func(t *testing.T) {
		var buf bytes.Buffer
		repo := &mockTaskRepository{
			completeErr: errors.New("db error"),
			failErr:     errors.New("db error"),
			retryErr:    errors.New("db error"),
		}
		w, reg := newTestWorker(t, repo)
		w.WithWorkerID("worker-log-dberr").WithLogger(logging.New(&buf))

		_ = reg.Register("ok.job", func(ctx context.Context, got task.Task) error { return nil })
		_ = reg.Register("retry.job", func(ctx context.Context, got task.Task) error {
			return task.NewRetryableError(errors.New("tmp"))
		})

		w.processTask(context.Background(), task.Task{ID: "t1", Type: "ok.job", Attempts: 1})
		w.processTask(context.Background(), task.Task{ID: "t2", Type: "retry.job", Attempts: 1})
		w.processTask(context.Background(), task.Task{ID: "t3", Type: "missing.job", Attempts: 1})

		// Idle worker start/stop should emit no logs.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		w.Start(ctx)

		entries := parseLogLines(t, buf.String())
		for _, e := range entries {
			msg := e["msg"]
			if msg == "Task execution completed" || msg == "Retry scheduled" || msg == "Task permanently failed" {
				t.Errorf("unexpected outcome log when repo failed: %+v", e)
			}
		}
	})
}

func TestWorker_CustomTimeoutsAndPollIntervals(t *testing.T) {
	repo := &mockTaskRepository{}
	w, _ := newTestWorker(t, repo)

	w.WithFinalizeTimeout(2*time.Second).
		WithForceExitGrace(100*time.Millisecond).
		WithPollIntervals(25*time.Millisecond, 50*time.Millisecond)

	if w.finalizeTimeout() != 2*time.Second {
		t.Errorf("finalizeTimeout() = %v, want 2s", w.finalizeTimeout())
	}
	if w.forceExitGrace() != 100*time.Millisecond {
		t.Errorf("forceExitGrace() = %v, want 100ms", w.forceExitGrace())
	}
	if w.pollInterval() != 25*time.Millisecond {
		t.Errorf("pollInterval() = %v, want 25ms", w.pollInterval())
	}
	if w.errorPollInterval() != 50*time.Millisecond {
		t.Errorf("errorPollInterval() = %v, want 50ms", w.errorPollInterval())
	}
}

func TestWorker_NotifierWakesIdleWorkerImmediately(t *testing.T) {
	repo := &mockTaskRepository{}
	notifier := NewNotifier(4)
	w, reg := newTestWorker(t, repo)
	// Very long fallback poll interval so test fails if worker relies on polling.
	w.WithPollIntervals(5*time.Second, 5*time.Second).WithNotifier(notifier)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	processed := make(chan string, 1)
	if err := reg.Register("fast.job", func(ctx context.Context, got task.Task) error {
		processed <- got.ID
		cancel()
		return nil
	}); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Start(ctx)
	}()

	// Let worker enter idle wait on the 5s poll timer.
	time.Sleep(30 * time.Millisecond)

	repo.mu.Lock()
	repo.tasks = append(repo.tasks, task.Task{ID: "task-wakeup-1", Type: "fast.job"})
	repo.mu.Unlock()
	notifier.Notify()

	select {
	case id := <-processed:
		if id != "task-wakeup-1" {
			t.Fatalf("processed task = %q, want task-wakeup-1", id)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("idle worker was not woken immediately by Notifier")
	}

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("worker did not exit after cancel")
	}
}
