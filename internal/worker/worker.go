package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type TaskRepository interface {
	ClaimNext(ctx context.Context, workerID string, leaseDuration time.Duration) (task.Task, bool, error)
	RenewLease(ctx context.Context, id string, workerID string, fencingToken int64, leaseDuration time.Duration) error
	Complete(ctx context.Context, id string, workerID string, fencingToken int64) error
	Fail(ctx context.Context, id string, workerID string, fencingToken int64, lastError ...string) error
	ScheduleRetry(ctx context.Context, id string, workerID string, fencingToken int64, availableAt time.Time, lastError string) error
}

type Worker struct {
	ID                int
	WorkerID          string
	Repo              TaskRepository
	Registry          *handler.Registry
	RetryPolicy       task.RetryPolicy
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
}

func New(id int, repo TaskRepository, registry *handler.Registry) *Worker {
	if repo == nil {
		panic("task repository cannot be nil")
	}
	if registry == nil {
		panic("handler registry cannot be nil")
	}

	return &Worker{
		ID:                id,
		WorkerID:          generateWorkerID(id),
		Repo:              repo,
		Registry:          registry,
		RetryPolicy:       task.DefaultRetryPolicy,
		LeaseDuration:     task.DefaultLeaseDuration,
		HeartbeatInterval: task.DefaultHeartbeatInterval,
	}
}

func (w *Worker) WithRetryPolicy(policy task.RetryPolicy) *Worker {
	w.RetryPolicy = policy
	return w
}

func (w *Worker) WithWorkerID(workerID string) *Worker {
	w.WorkerID = workerID
	return w
}

func (w *Worker) WithLeaseConfig(leaseDuration, heartbeatInterval time.Duration) *Worker {
	w.LeaseDuration = leaseDuration
	w.HeartbeatInterval = heartbeatInterval
	return w
}

func (w *Worker) workerID() string {
	if w.WorkerID != "" {
		return w.WorkerID
	}
	return fmt.Sprintf("worker-%d", w.ID)
}

func (w *Worker) leaseDuration() time.Duration {
	if w.LeaseDuration > 0 {
		return w.LeaseDuration
	}
	return task.DefaultLeaseDuration
}

func (w *Worker) heartbeatInterval() time.Duration {
	if w.HeartbeatInterval > 0 {
		return w.HeartbeatInterval
	}
	return task.DefaultHeartbeatInterval
}

func generateWorkerID(id int) string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("worker-%d-%d", id, time.Now().UnixNano())
	}
	return fmt.Sprintf("worker-%d-%s", id, hex.EncodeToString(b[:]))
}

func (w *Worker) Start(ctx context.Context) {
	workerID := w.workerID()
	fmt.Printf("Worker %d (%s) started\n", w.ID, workerID)

	for {
		if err := ctx.Err(); err != nil {
			fmt.Printf("Worker %d shutting down\n", w.ID)
			return
		}

		t, ok, err := w.Repo.ClaimNext(ctx, workerID, w.leaseDuration())
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				fmt.Printf("Worker %d shutting down\n", w.ID)
				return
			}

			fmt.Printf("Worker %d: claim task failed: %v\n", w.ID, err)

			if !sleep(ctx, time.Second) {
				fmt.Printf("Worker %d shutting down\n", w.ID)
				return
			}
			continue
		}

		if !ok {
			if !sleep(ctx, 100*time.Millisecond) {
				fmt.Printf("Worker %d shutting down\n", w.ID)
				return
			}
			continue
		}

		w.processTask(ctx, t)
	}
}

func (w *Worker) processTask(ctx context.Context, t task.Task) {
	workerID := w.workerID()
	if t.WorkerID != nil && *t.WorkerID != "" {
		workerID = *t.WorkerID
	}
	fencingToken := t.FencingToken

	fmt.Printf("Worker %d started task %s (%s)\n", w.ID, t.ID, t.Type)

	h, err := w.Registry.Get(t.Type)
	if err != nil {
		fmt.Printf("Worker %d: cannot execute task %s: %v\n", w.ID, t.ID, err)
		if failErr := w.Repo.Fail(ctx, t.ID, workerID, fencingToken, err.Error()); failErr != nil {
			fmt.Printf("Worker %d: failing task %s failed: %v\n", w.ID, t.ID, failErr)
		}
		return
	}

	taskCtx, cancelTask := context.WithCancel(ctx)
	defer cancelTask()

	hbCtx, stopHB := context.WithCancel(ctx)
	hbDone := make(chan struct{})
	var leaseLost atomic.Bool

	go func() {
		defer close(hbDone)
		w.runHeartbeat(hbCtx, t.ID, workerID, fencingToken, cancelTask, &leaseLost)
	}()

	err = h(taskCtx, t)

	stopHB()
	<-hbDone

	if leaseLost.Load() {
		fmt.Printf("Worker %d: lost lease for task %s (token=%d), skipping finalization\n", w.ID, t.ID, fencingToken)
		return
	}

	if err != nil {
		fmt.Printf("Worker %d: task %s failed: %v\n", w.ID, t.ID, err)
		w.handleTaskError(ctx, t, workerID, fencingToken, err)
		return
	}

	if err := w.Repo.Complete(ctx, t.ID, workerID, fencingToken); err != nil {
		fmt.Printf("Worker %d: completing task %s failed: %v\n", w.ID, t.ID, err)
		return
	}

	fmt.Printf("Worker %d completed task %s\n", w.ID, t.ID)
}

func (w *Worker) runHeartbeat(
	ctx context.Context,
	taskID string,
	workerID string,
	fencingToken int64,
	cancelTask context.CancelFunc,
	leaseLost *atomic.Bool,
) {
	ticker := time.NewTicker(w.heartbeatInterval())
	defer ticker.Stop()

	leaseDuration := w.leaseDuration()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.Repo.RenewLease(ctx, taskID, workerID, fencingToken, leaseDuration); err != nil {
				if ctx.Err() != nil {
					return
				}
				if errors.Is(err, task.ErrLeaseLost) {
					fmt.Printf("Worker %d: lease lost for task %s (token=%d)\n", w.ID, taskID, fencingToken)
					leaseLost.Store(true)
					cancelTask()
					return
				}
				fmt.Printf("Worker %d: heartbeat failed for task %s: %v\n", w.ID, taskID, err)
			}
		}
	}
}

func (w *Worker) handleTaskError(ctx context.Context, t task.Task, workerID string, fencingToken int64, err error) {
	isRetryable := task.IsRetryable(err)
	if w.RetryPolicy.IsRetryable != nil {
		isRetryable = w.RetryPolicy.IsRetryable(err)
	}

	if !isRetryable {
		if failErr := w.Repo.Fail(ctx, t.ID, workerID, fencingToken, err.Error()); failErr != nil {
			fmt.Printf("Worker %d: failing task %s failed: %v\n", w.ID, t.ID, failErr)
		}
		return
	}

	attempts := t.Attempts
	if attempts <= 0 {
		attempts = 1
	}

	maxAttempts := w.RetryPolicy.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = task.DefaultMaxAttempts
	}

	if attempts >= maxAttempts {
		fmt.Printf("Worker %d: task %s exhausted max attempts (%d/%d)\n", w.ID, t.ID, attempts, maxAttempts)
		if failErr := w.Repo.Fail(ctx, t.ID, workerID, fencingToken, err.Error()); failErr != nil {
			fmt.Printf("Worker %d: failing task %s failed: %v\n", w.ID, t.ID, failErr)
		}
		return
	}

	delay := w.RetryPolicy.NextDelay(attempts)
	availableAt := time.Now().Add(delay)

	fmt.Printf("Worker %d: scheduling retry for task %s (attempt %d/%d) in %v\n", w.ID, t.ID, attempts, maxAttempts, delay)
	if retryErr := w.Repo.ScheduleRetry(ctx, t.ID, workerID, fencingToken, availableAt, err.Error()); retryErr != nil {
		fmt.Printf("Worker %d: scheduling retry for task %s failed: %v\n", w.ID, t.ID, retryErr)
	}
}

func sleep(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
