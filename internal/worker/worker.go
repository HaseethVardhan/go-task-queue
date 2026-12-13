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

type Metrics interface {
	TaskCompleted(taskType string)
	TaskFailed(taskType string)
	TaskRetried(taskType string)
	ObserveTaskDuration(taskType string, duration time.Duration)
	WorkerBusyInc()
	WorkerBusyDec()
}

type TaskRepository interface {
	ClaimNext(ctx context.Context, workerID string, leaseDuration time.Duration) (task.Task, bool, error)
	RenewLease(ctx context.Context, id string, workerID string, fencingToken int64, leaseDuration time.Duration) error
	Complete(ctx context.Context, id string, workerID string, fencingToken int64) error
	Fail(ctx context.Context, id string, workerID string, fencingToken int64, lastError ...string) error
	ScheduleRetry(ctx context.Context, id string, workerID string, fencingToken int64, availableAt time.Time, lastError string) error
}

const (
	DefaultShutdownTimeout = 15 * time.Second
	defaultFinalizeTimeout = 5 * time.Second
	defaultForceExitGrace  = 250 * time.Millisecond
)

type Worker struct {
	ID                int
	WorkerID          string
	Repo              TaskRepository
	Registry          *handler.Registry
	RetryPolicy       task.RetryPolicy
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	ShutdownTimeout   time.Duration
	Metrics           Metrics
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
		ShutdownTimeout:   DefaultShutdownTimeout,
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

func (w *Worker) WithShutdownTimeout(timeout time.Duration) *Worker {
	w.ShutdownTimeout = timeout
	return w
}

func (w *Worker) WithMetrics(m Metrics) *Worker {
	w.Metrics = m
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

func (w *Worker) shutdownTimeout() time.Duration {
	if w.ShutdownTimeout > 0 {
		return w.ShutdownTimeout
	}
	return DefaultShutdownTimeout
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
	if w.Metrics != nil {
		w.Metrics.WorkerBusyInc()
		defer w.Metrics.WorkerBusyDec()
	}

	workerID := w.workerID()
	if t.WorkerID != nil && *t.WorkerID != "" {
		workerID = *t.WorkerID
	}
	fencingToken := t.FencingToken

	fmt.Printf("Worker %d started task %s (%s)\n", w.ID, t.ID, t.Type)

	h, err := w.Registry.Get(t.Type)
	if err != nil {
		fmt.Printf("Worker %d: cannot execute task %s: %v\n", w.ID, t.ID, err)
		finalizeCtx, cancelFinalize := context.WithTimeout(context.Background(), defaultFinalizeTimeout)
		defer cancelFinalize()
		if failErr := w.Repo.Fail(finalizeCtx, t.ID, workerID, fencingToken, err.Error()); failErr != nil {
			fmt.Printf("Worker %d: failing task %s failed: %v\n", w.ID, t.ID, failErr)
		} else if w.Metrics != nil {
			w.Metrics.TaskFailed(t.Type)
		}
		return
	}

	taskCtx, cancelTask := context.WithCancel(context.Background())
	defer cancelTask()

	hbCtx, stopHB := context.WithCancel(context.Background())
	hbDone := make(chan struct{})
	var leaseLost atomic.Bool

	go func() {
		defer close(hbDone)
		w.runHeartbeat(hbCtx, t.ID, workerID, fencingToken, cancelTask, &leaseLost)
	}()

	resCh := make(chan error, 1)
	execStart := time.Now()
	go func() {
		defer func() {
			if r := recover(); r != nil {
				resCh <- fmt.Errorf("task handler panic: %v", r)
			}
		}()
		resCh <- h(taskCtx, t)
	}()

	var handlerErr error
	var handlerFinished bool
	var shutdownTimedOut bool

	select {
	case handlerErr = <-resCh:
		handlerFinished = true
	case <-ctx.Done():
		timer := time.NewTimer(w.shutdownTimeout())
		select {
		case handlerErr = <-resCh:
			timer.Stop()
			handlerFinished = true
		case <-timer.C:
			shutdownTimedOut = true
			cancelTask()
			stopHB()
			<-hbDone

			grace := time.NewTimer(defaultForceExitGrace)
			select {
			case <-resCh:
				grace.Stop()
				handlerFinished = true
			case <-grace.C:
				fmt.Printf("Worker %d: task %s did not exit within cancellation grace period\n", w.ID, t.ID)
			}
		}
	}

	if handlerFinished && w.Metrics != nil {
		w.Metrics.ObserveTaskDuration(t.Type, time.Since(execStart))
	}

	stopHB()
	<-hbDone

	if shutdownTimedOut {
		fmt.Printf("Worker %d: shutdown timeout exceeded for task %s (token=%d), leaving lease for recovery\n", w.ID, t.ID, fencingToken)
		return
	}

	if leaseLost.Load() {
		fmt.Printf("Worker %d: lost lease for task %s (token=%d), skipping finalization\n", w.ID, t.ID, fencingToken)
		return
	}

	finalizeCtx, cancelFinalize := context.WithTimeout(context.Background(), defaultFinalizeTimeout)
	defer cancelFinalize()

	if handlerErr != nil {
		fmt.Printf("Worker %d: task %s failed: %v\n", w.ID, t.ID, handlerErr)
		w.handleTaskError(finalizeCtx, t, workerID, fencingToken, handlerErr)
		return
	}

	if err := w.Repo.Complete(finalizeCtx, t.ID, workerID, fencingToken); err != nil {
		fmt.Printf("Worker %d: completing task %s failed: %v\n", w.ID, t.ID, err)
		return
	}
	if w.Metrics != nil {
		w.Metrics.TaskCompleted(t.Type)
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
	if task.IsPermanent(err) {
		isRetryable = false
	}

	if !isRetryable {
		if failErr := w.Repo.Fail(ctx, t.ID, workerID, fencingToken, err.Error()); failErr != nil {
			fmt.Printf("Worker %d: failing task %s failed: %v\n", w.ID, t.ID, failErr)
		} else if w.Metrics != nil {
			w.Metrics.TaskFailed(t.Type)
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
		} else if w.Metrics != nil {
			w.Metrics.TaskFailed(t.Type)
		}
		return
	}

	delay := w.RetryPolicy.NextDelay(attempts)
	availableAt := time.Now().Add(delay)

	fmt.Printf("Worker %d: scheduling retry for task %s (attempt %d/%d) in %v\n", w.ID, t.ID, attempts, maxAttempts, delay)
	if retryErr := w.Repo.ScheduleRetry(ctx, t.ID, workerID, fencingToken, availableAt, err.Error()); retryErr != nil {
		fmt.Printf("Worker %d: scheduling retry for task %s failed: %v\n", w.ID, t.ID, retryErr)
	} else if w.Metrics != nil {
		w.Metrics.TaskRetried(t.Type)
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
