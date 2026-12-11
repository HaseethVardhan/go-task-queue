package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/simulation"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
	"github.com/HaseethVardhan/go-task-queue/internal/worker"
)

func TestEmailDelivery_Retries_SingleRecord(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	taskID := "test-email-retry-001"
	insertEmailTask(t, db, taskID, json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0,"to":"retry@example.com"}`))

	simReg := handler.NewRegistry()
	if err := simulation.RegisterHandlers(simReg, repo); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}
	realEmailHandler, err := simReg.Get("email.send")
	if err != nil {
		t.Fatalf("Get(email.send) error = %v", err)
	}

	var execAttempts atomic.Int32
	reg := handler.NewRegistry()
	if err := reg.Register("email.send", func(hCtx context.Context, tk task.Task) error {
		attempt := execAttempts.Add(1)
		if err := realEmailHandler(hCtx, tk); err != nil {
			return err
		}
		if attempt == 1 {
			// Simulate transient failure after email delivery was recorded.
			return task.NewRetryableError(errors.New("transient smtp ack timeout"))
		}
		return nil
	}); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	w := worker.New(1, repo, reg).
		WithWorkerID("email-retry-worker").
		WithRetryPolicy(task.RetryPolicy{
			MaxAttempts: 3,
			BaseDelay:   10 * time.Millisecond,
			MaxDelay:    20 * time.Millisecond,
		})

	done := runWorkerUntilStopped(ctx, w)

	got := waitForTaskStatus(t, repo, taskID, task.StatusCompleted, 4*time.Second)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not shut down in time")
	}

	if got.Status != task.StatusCompleted {
		t.Errorf("Status = %q, want completed", got.Status)
	}
	if got.Attempts != 2 {
		t.Errorf("Attempts = %d, want 2", got.Attempts)
	}
	if execAttempts.Load() != 2 {
		t.Errorf("execAttempts = %d, want 2", execAttempts.Load())
	}
	if count := countEmailDeliveriesByKey(t, db, taskID); count != 1 {
		t.Errorf("email_deliveries count = %d, want 1", count)
	}
}

func TestEmailDelivery_CrashRecovery_SingleRecord(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	taskID := "test-email-crash-001"
	insertEmailTask(t, db, taskID, json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0,"to":"crash@example.com"}`))

	simReg := handler.NewRegistry()
	if err := simulation.RegisterHandlers(simReg, repo); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}
	realEmailHandler, err := simReg.Get("email.send")
	if err != nil {
		t.Fatalf("Get(email.send) error = %v", err)
	}

	// Worker 1 claims with a short lease, executes email.send (recording delivery),
	// and crashes before calling Complete.
	claimed, ok, err := repo.ClaimNext(ctx, "crashed-worker-1", 60*time.Millisecond)
	if err != nil || !ok || claimed.ID != taskID {
		t.Fatalf("ClaimNext() ok=%v id=%q err=%v", ok, claimed.ID, err)
	}
	if err := realEmailHandler(ctx, claimed); err != nil {
		t.Fatalf("crashed worker email handler error = %v", err)
	}

	// Wait for lease to expire (simulating worker crash before Complete).
	time.Sleep(100 * time.Millisecond)

	// Worker 2 recovers and runs email.send again via the full worker loop.
	wCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	w2 := worker.New(2, repo, simReg).
		WithWorkerID("recovery-worker-2").
		WithLeaseConfig(time.Second, 200*time.Millisecond)

	done := runWorkerUntilStopped(wCtx, w2)

	got := waitForTaskStatus(t, repo, taskID, task.StatusCompleted, 4*time.Second)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery worker did not shut down in time")
	}

	// If the crashed worker had woken up late and tried to complete with its stale token,
	// fencing rejects it.
	if err := repo.Complete(ctx, taskID, "crashed-worker-1", claimed.FencingToken); !errors.Is(err, task.ErrLeaseLost) {
		t.Errorf("stale worker Complete() error = %v, want ErrLeaseLost", err)
	}

	if got.Status != task.StatusCompleted || got.Attempts != 2 || got.FencingToken != 2 {
		t.Errorf("task = %+v, want completed with attempts=2 fencing_token=2", got)
	}
	if count := countEmailDeliveriesByKey(t, db, taskID); count != 1 {
		t.Errorf("email_deliveries count = %d, want 1", count)
	}
}

func TestEmailDelivery_ConcurrentExecution_SingleRecord(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const numTasks = 6
	const numWorkers = 4
	sharedKey := "logical-email-op-concurrent-001"
	payload := json.RawMessage(fmt.Sprintf(`{"minDurationMs":0,"maxDurationMs":0,"idempotencyKey":%q}`, sharedKey))

	taskIDs := make([]string, numTasks)
	for i := 0; i < numTasks; i++ {
		taskIDs[i] = fmt.Sprintf("test-email-conc-%02d", i)
		insertEmailTask(t, db, taskIDs[i], payload)
	}

	reg := handler.NewRegistry()
	if err := simulation.RegisterHandlers(reg, repo); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}

	var wg sync.WaitGroup
	for i := 1; i <= numWorkers; i++ {
		w := worker.New(i, repo, reg).
			WithWorkerID(fmt.Sprintf("conc-email-worker-%d", i)).
			WithLeaseConfig(time.Second, 200*time.Millisecond)
		wg.Add(1)
		go func(wk *worker.Worker) {
			defer wg.Done()
			wk.Start(ctx)
		}(w)
	}

	for _, id := range taskIDs {
		waitForTaskStatus(t, repo, id, task.StatusCompleted, 4*time.Second)
	}

	cancel()
	wg.Wait()

	if count := countEmailDeliveriesByKey(t, db, sharedKey); count != 1 {
		t.Errorf("email_deliveries count for key %q = %d, want 1", sharedKey, count)
	}
}

func TestEmailDelivery_ConcurrentHandlerRace_SingleRecord(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewTaskRepository(db)
	ctx := context.Background()

	taskID := "test-email-handler-race-001"
	insertEmailTask(t, db, taskID, json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0}`))

	reg := handler.NewRegistry()
	if err := simulation.RegisterHandlers(reg, repo); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}
	emailHandler, err := reg.Get("email.send")
	if err != nil {
		t.Fatalf("Get(email.send) error = %v", err)
	}

	const runners = 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, runners)

	tk := task.Task{
		ID:      taskID,
		Type:    "email.send",
		Payload: json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0}`),
	}

	for i := 0; i < runners; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := emailHandler(ctx, tk); err != nil {
				errs <- err
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Errorf("concurrent emailHandler error = %v", err)
	}
	if count := countEmailDeliveriesByKey(t, db, taskID); count != 1 {
		t.Errorf("email_deliveries count = %d, want 1", count)
	}
}
