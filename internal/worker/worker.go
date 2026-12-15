package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/logging"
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
	DefaultShutdownTimeout   = 15 * time.Second
	defaultFinalizeTimeout   = 5 * time.Second
	defaultForceExitGrace    = 250 * time.Millisecond
	defaultPollInterval      = 100 * time.Millisecond
	defaultErrorPollInterval = 1 * time.Second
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
	FinalizeTimeout   time.Duration
	ForceExitGrace    time.Duration
	PollInterval      time.Duration
	ErrorPollInterval time.Duration
	Metrics           Metrics
	Logger            *slog.Logger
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
		FinalizeTimeout:   defaultFinalizeTimeout,
		ForceExitGrace:    defaultForceExitGrace,
		PollInterval:      defaultPollInterval,
		ErrorPollInterval: defaultErrorPollInterval,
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

// WithFinalizeTimeout sets the timeout used when finalizing task status updates in storage.
func (w *Worker) WithFinalizeTimeout(timeout time.Duration) *Worker {
	w.FinalizeTimeout = timeout
	return w
}

// WithForceExitGrace sets the grace period after cancelling a task during shutdown timeout.
func (w *Worker) WithForceExitGrace(grace time.Duration) *Worker {
	w.ForceExitGrace = grace
	return w
}

// WithPollIntervals sets the idle and error poll sleep durations for the worker loop.
func (w *Worker) WithPollIntervals(pollInterval, errorPollInterval time.Duration) *Worker {
	w.PollInterval = pollInterval
	w.ErrorPollInterval = errorPollInterval
	return w
}

func (w *Worker) WithMetrics(m Metrics) *Worker {
	w.Metrics = m
	return w
}

func (w *Worker) WithLogger(l *slog.Logger) *Worker {
	w.Logger = l
	return w
}

func (w *Worker) log() *slog.Logger {
	if w.Logger != nil {
		return w.Logger
	}
	return slog.Default()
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

func (w *Worker) finalizeTimeout() time.Duration {
	if w.FinalizeTimeout > 0 {
		return w.FinalizeTimeout
	}
	return defaultFinalizeTimeout
}

func (w *Worker) forceExitGrace() time.Duration {
	if w.ForceExitGrace > 0 {
		return w.ForceExitGrace
	}
	return defaultForceExitGrace
}

func (w *Worker) pollInterval() time.Duration {
	if w.PollInterval > 0 {
		return w.PollInterval
	}
	return defaultPollInterval
}

func (w *Worker) errorPollInterval() time.Duration {
	if w.ErrorPollInterval > 0 {
		return w.ErrorPollInterval
	}
	return defaultErrorPollInterval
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

	for {
		if err := ctx.Err(); err != nil {
			return
		}

		t, ok, err := w.Repo.ClaimNext(ctx, workerID, w.leaseDuration())
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return
			}

			if !sleep(ctx, w.errorPollInterval()) {
				return
			}
			continue
		}

		if !ok {
			if !sleep(ctx, w.pollInterval()) {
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
	attempt := t.Attempts
	if attempt <= 0 {
		attempt = 1
	}

	w.log().Info("Task execution started",
		slog.String(logging.FieldTaskID, t.ID),
		slog.String(logging.FieldTaskType, t.Type),
		slog.String(logging.FieldWorkerID, workerID),
		slog.Int(logging.FieldAttempt, attempt),
	)

	h, err := w.Registry.Get(t.Type)
	if err != nil {
		finalizeCtx, cancelFinalize := context.WithTimeout(context.Background(), w.finalizeTimeout())
		defer cancelFinalize()
		w.failTask(finalizeCtx, t, workerID, fencingToken, attempt, err)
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

			grace := time.NewTimer(w.forceExitGrace())
			select {
			case <-resCh:
				grace.Stop()
				handlerFinished = true
			case <-grace.C:
			}
		}
	}

	var execDuration time.Duration
	if handlerFinished {
		execDuration = time.Since(execStart)
		if w.Metrics != nil {
			w.Metrics.ObserveTaskDuration(t.Type, execDuration)
		}
	}

	stopHB()
	<-hbDone

	if shutdownTimedOut {
		return
	}

	if leaseLost.Load() {
		return
	}

	finalizeCtx, cancelFinalize := context.WithTimeout(context.Background(), w.finalizeTimeout())
	defer cancelFinalize()

	if handlerErr != nil {
		w.log().Warn("Task execution failed",
			slog.String(logging.FieldTaskID, t.ID),
			slog.String(logging.FieldTaskType, t.Type),
			slog.String(logging.FieldWorkerID, workerID),
			slog.Int(logging.FieldAttempt, attempt),
			slog.Int64(logging.FieldDurationMs, execDuration.Milliseconds()),
			slog.String(logging.FieldError, handlerErr.Error()),
		)
		w.handleTaskError(finalizeCtx, t, workerID, fencingToken, handlerErr)
		return
	}

	if err := w.Repo.Complete(finalizeCtx, t.ID, workerID, fencingToken); err != nil {
		return
	}
	if w.Metrics != nil {
		w.Metrics.TaskCompleted(t.Type)
	}

	w.log().Info("Task execution completed",
		slog.String(logging.FieldTaskID, t.ID),
		slog.String(logging.FieldTaskType, t.Type),
		slog.String(logging.FieldWorkerID, workerID),
		slog.Int(logging.FieldAttempt, attempt),
		slog.Int64(logging.FieldDurationMs, execDuration.Milliseconds()),
	)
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
					leaseLost.Store(true)
					cancelTask()
					return
				}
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

	attempts := t.Attempts
	if attempts <= 0 {
		attempts = 1
	}

	if !isRetryable {
		w.failTask(ctx, t, workerID, fencingToken, attempts, err)
		return
	}

	maxAttempts := w.RetryPolicy.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = task.DefaultMaxAttempts
	}

	if attempts >= maxAttempts {
		w.failTask(ctx, t, workerID, fencingToken, attempts, err)
		return
	}

	delay := w.RetryPolicy.NextDelay(attempts)
	availableAt := time.Now().Add(delay)

	if retryErr := w.Repo.ScheduleRetry(ctx, t.ID, workerID, fencingToken, availableAt, err.Error()); retryErr != nil {
		return
	}
	if w.Metrics != nil {
		w.Metrics.TaskRetried(t.Type)
	}
	w.log().Warn("Retry scheduled",
		slog.String(logging.FieldTaskID, t.ID),
		slog.String(logging.FieldTaskType, t.Type),
		slog.String(logging.FieldWorkerID, workerID),
		slog.Int(logging.FieldAttempt, attempts),
		slog.String(logging.FieldError, err.Error()),
	)
}

func (w *Worker) failTask(ctx context.Context, t task.Task, workerID string, fencingToken int64, attempt int, err error) {
	if failErr := w.Repo.Fail(ctx, t.ID, workerID, fencingToken, err.Error()); failErr != nil {
		return
	}
	if w.Metrics != nil {
		w.Metrics.TaskFailed(t.Type)
	}
	w.log().Error("Task permanently failed",
		slog.String(logging.FieldTaskID, t.ID),
		slog.String(logging.FieldTaskType, t.Type),
		slog.String(logging.FieldWorkerID, workerID),
		slog.Int(logging.FieldAttempt, attempt),
		slog.String(logging.FieldError, err.Error()),
	)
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
