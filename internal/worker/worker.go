package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	randv2 "math/rand/v2"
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
	Notifier          *Notifier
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

// WithNotifier attaches a work Notifier to wake this worker immediately on new tasks.
func (w *Worker) WithNotifier(n *Notifier) *Worker {
	w.Notifier = n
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
	basePoll := w.pollInterval()
	maxIdlePoll := basePoll * 8
	if maxIdlePoll > time.Second {
		maxIdlePoll = time.Second
	}
	if maxIdlePoll < basePoll {
		maxIdlePoll = basePoll
	}
	idlePoll := basePoll
	wokenByNotify := false

	pollTimer := time.NewTimer(0)
	if !pollTimer.Stop() {
		select {
		case <-pollTimer.C:
		default:
		}
	}
	defer pollTimer.Stop()

	for {
		if err := ctx.Err(); err != nil {
			return
		}

		seenSeq := w.Notifier.Seq()
		t, ok, err := w.Repo.ClaimNext(ctx, workerID, w.leaseDuration())
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return
			}

			idlePoll = basePoll
			wokenByNotify = false
			if !sleepWithTimer(ctx, pollTimer, w.errorPollInterval()) {
				return
			}
			continue
		}

		if !ok {
			var cont bool
			cont, wokenByNotify = w.Notifier.WaitWithTimer(ctx, seenSeq, pollTimer, jitterDuration(idlePoll))
			if !cont {
				return
			}
			if wokenByNotify {
				idlePoll = basePoll
			} else if idlePoll < maxIdlePoll {
				idlePoll *= 2
				if idlePoll > maxIdlePoll {
					idlePoll = maxIdlePoll
				}
			}
			continue
		}

		idlePoll = basePoll
		if !wokenByNotify && w.Notifier != nil {
			// Work found on fallback poll (e.g. external producer or delayed retry); wake a peer.
			w.Notifier.Notify()
		}
		wokenByNotify = false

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

	logger := w.log()
	if logger.Enabled(ctx, slog.LevelInfo) {
		logger.LogAttrs(ctx, slog.LevelInfo, "Task execution started",
			slog.String(logging.FieldTaskID, t.ID),
			slog.String(logging.FieldTaskType, t.Type),
			slog.String(logging.FieldWorkerID, workerID),
			slog.Int(logging.FieldAttempt, attempt),
		)
	}

	h, err := w.Registry.Get(t.Type)
	if err != nil {
		finalizeCtx, cancelFinalize := context.WithTimeout(context.Background(), w.finalizeTimeout())
		defer cancelFinalize()
		w.failTask(finalizeCtx, t, workerID, fencingToken, attempt, err)
		return
	}

	taskCtx, cancelTask := context.WithCancel(context.Background())
	defer cancelTask()

	hbInterval := w.heartbeatInterval()
	hbTimer := time.NewTimer(hbInterval)
	defer hbTimer.Stop()

	var hbStarted bool
	var hbCtx context.Context
	var stopHB context.CancelFunc
	var hbDone chan struct{}
	var leaseLost atomic.Bool

	startHeartbeat := func() {
		if hbStarted {
			return
		}
		hbStarted = true
		hbCtx, stopHB = context.WithCancel(context.Background())
		hbDone = make(chan struct{})
		go func() {
			defer close(hbDone)
			w.runHeartbeatImmediate(hbCtx, t.ID, workerID, fencingToken, hbInterval, cancelTask, &leaseLost)
		}()
	}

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

waitLoop:
	for {
		select {
		case handlerErr = <-resCh:
			hbTimer.Stop()
			handlerFinished = true
			break waitLoop
		case <-hbTimer.C:
			startHeartbeat()
		case <-ctx.Done():
			shutdownTimer := time.NewTimer(w.shutdownTimeout())
		drainLoop:
			for {
				select {
				case handlerErr = <-resCh:
					shutdownTimer.Stop()
					hbTimer.Stop()
					handlerFinished = true
					break drainLoop
				case <-hbTimer.C:
					startHeartbeat()
				case <-shutdownTimer.C:
					hbTimer.Stop()
					shutdownTimedOut = true
					cancelTask()
					if hbStarted {
						stopHB()
						<-hbDone
					}

					grace := time.NewTimer(w.forceExitGrace())
					select {
					case <-resCh:
						grace.Stop()
						handlerFinished = true
					case <-grace.C:
					}
					break drainLoop
				}
			}
			break waitLoop
		}
	}

	var execDuration time.Duration
	if handlerFinished {
		execDuration = time.Since(execStart)
		if w.Metrics != nil {
			w.Metrics.ObserveTaskDuration(t.Type, execDuration)
		}
	}

	if hbStarted {
		stopHB()
		<-hbDone
	}

	if shutdownTimedOut {
		return
	}

	if leaseLost.Load() {
		return
	}

	finalizeCtx, cancelFinalize := context.WithTimeout(context.Background(), w.finalizeTimeout())
	defer cancelFinalize()

	if handlerErr != nil {
		if logger.Enabled(finalizeCtx, slog.LevelWarn) {
			logger.LogAttrs(finalizeCtx, slog.LevelWarn, "Task execution failed",
				slog.String(logging.FieldTaskID, t.ID),
				slog.String(logging.FieldTaskType, t.Type),
				slog.String(logging.FieldWorkerID, workerID),
				slog.Int(logging.FieldAttempt, attempt),
				slog.Int64(logging.FieldDurationMs, execDuration.Milliseconds()),
				slog.String(logging.FieldError, handlerErr.Error()),
			)
		}
		w.handleTaskError(finalizeCtx, t, workerID, fencingToken, handlerErr)
		return
	}

	if err := w.Repo.Complete(finalizeCtx, t.ID, workerID, fencingToken); err != nil {
		return
	}
	if w.Metrics != nil {
		w.Metrics.TaskCompleted(t.Type)
	}

	if logger.Enabled(finalizeCtx, slog.LevelInfo) {
		logger.LogAttrs(finalizeCtx, slog.LevelInfo, "Task execution completed",
			slog.String(logging.FieldTaskID, t.ID),
			slog.String(logging.FieldTaskType, t.Type),
			slog.String(logging.FieldWorkerID, workerID),
			slog.Int(logging.FieldAttempt, attempt),
			slog.Int64(logging.FieldDurationMs, execDuration.Milliseconds()),
		)
	}
}

func (w *Worker) runHeartbeatImmediate(
	ctx context.Context,
	taskID string,
	workerID string,
	fencingToken int64,
	interval time.Duration,
	cancelTask context.CancelFunc,
	leaseLost *atomic.Bool,
) {
	leaseDuration := w.leaseDuration()
	renew := func() bool {
		if err := w.Repo.RenewLease(ctx, taskID, workerID, fencingToken, leaseDuration); err != nil {
			if ctx.Err() != nil {
				return false
			}
			if errors.Is(err, task.ErrLeaseLost) {
				leaseLost.Store(true)
				cancelTask()
				return false
			}
		}
		return true
	}

	if !renew() {
		return
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !renew() {
				return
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
	if w.Notifier != nil {
		if delay <= 0 {
			w.Notifier.Notify()
		} else {
			time.AfterFunc(delay, w.Notifier.Notify)
		}
	}
	if w.Metrics != nil {
		w.Metrics.TaskRetried(t.Type)
	}
	if logger := w.log(); logger.Enabled(ctx, slog.LevelWarn) {
		logger.LogAttrs(ctx, slog.LevelWarn, "Retry scheduled",
			slog.String(logging.FieldTaskID, t.ID),
			slog.String(logging.FieldTaskType, t.Type),
			slog.String(logging.FieldWorkerID, workerID),
			slog.Int(logging.FieldAttempt, attempts),
			slog.String(logging.FieldError, err.Error()),
		)
	}
}

func (w *Worker) failTask(ctx context.Context, t task.Task, workerID string, fencingToken int64, attempt int, err error) {
	if failErr := w.Repo.Fail(ctx, t.ID, workerID, fencingToken, err.Error()); failErr != nil {
		return
	}
	if w.Metrics != nil {
		w.Metrics.TaskFailed(t.Type)
	}
	if logger := w.log(); logger.Enabled(ctx, slog.LevelError) {
		logger.LogAttrs(ctx, slog.LevelError, "Task permanently failed",
			slog.String(logging.FieldTaskID, t.ID),
			slog.String(logging.FieldTaskType, t.Type),
			slog.String(logging.FieldWorkerID, workerID),
			slog.Int(logging.FieldAttempt, attempt),
			slog.String(logging.FieldError, err.Error()),
		)
	}
}

func jitterDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	quarter := int64(d / 4)
	if quarter <= 0 {
		return d
	}
	return d - time.Duration(quarter) + time.Duration(randv2Int64N(quarter*2+1))
}

func randv2Int64N(n int64) int64 {
	return randv2.Int64N(n)
}

func sleep(ctx context.Context, duration time.Duration) bool {
	return sleepWithTimer(ctx, nil, duration)
}

func sleepWithTimer(ctx context.Context, timer *time.Timer, duration time.Duration) bool {
	if timer == nil {
		timer = time.NewTimer(duration)
	} else {
		timer.Reset(duration)
	}
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
