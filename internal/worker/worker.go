package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type TaskRepository interface {
	ClaimNext(ctx context.Context) (task.Task, bool, error)
	Complete(ctx context.Context, id string) error
	Fail(ctx context.Context, id string, lastError ...string) error
	ScheduleRetry(ctx context.Context, id string, availableAt time.Time, lastError string) error
}

type Worker struct {
	ID          int
	Repo        TaskRepository
	Registry    *handler.Registry
	RetryPolicy task.RetryPolicy
}

func New(id int, repo TaskRepository, registry *handler.Registry) *Worker {
	if repo == nil {
		panic("task repository cannot be nil")
	}
	if registry == nil {
		panic("handler registry cannot be nil")
	}

	return &Worker{
		ID:          id,
		Repo:        repo,
		Registry:    registry,
		RetryPolicy: task.DefaultRetryPolicy,
	}
}

func (w *Worker) WithRetryPolicy(policy task.RetryPolicy) *Worker {
	w.RetryPolicy = policy
	return w
}

func (w *Worker) Start(ctx context.Context) {
	fmt.Printf("Worker %d started\n", w.ID)

	for {
		if err := ctx.Err(); err != nil {
			fmt.Printf("Worker %d shutting down\n", w.ID)
			return
		}

		t, ok, err := w.Repo.ClaimNext(ctx)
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
	fmt.Printf("Worker %d started task %s (%s)\n", w.ID, t.ID, t.Type)

	h, err := w.Registry.Get(t.Type)
	if err != nil {
		fmt.Printf("Worker %d: cannot execute task %s: %v\n", w.ID, t.ID, err)
		if failErr := w.Repo.Fail(ctx, t.ID, err.Error()); failErr != nil {
			fmt.Printf("Worker %d: failing task %s failed: %v\n", w.ID, t.ID, failErr)
		}
		return
	}

	if err := h(ctx, t); err != nil {
		fmt.Printf("Worker %d: task %s failed: %v\n", w.ID, t.ID, err)
		w.handleTaskError(ctx, t, err)
		return
	}

	if err := w.Repo.Complete(ctx, t.ID); err != nil {
		fmt.Printf("Worker %d: completing task %s failed: %v\n", w.ID, t.ID, err)
		return
	}

	fmt.Printf("Worker %d completed task %s\n", w.ID, t.ID)
}

func (w *Worker) handleTaskError(ctx context.Context, t task.Task, err error) {
	isRetryable := task.IsRetryable(err)
	if w.RetryPolicy.IsRetryable != nil {
		isRetryable = w.RetryPolicy.IsRetryable(err)
	}

	if !isRetryable {
		if failErr := w.Repo.Fail(ctx, t.ID, err.Error()); failErr != nil {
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
		if failErr := w.Repo.Fail(ctx, t.ID, err.Error()); failErr != nil {
			fmt.Printf("Worker %d: failing task %s failed: %v\n", w.ID, t.ID, failErr)
		}
		return
	}

	delay := w.RetryPolicy.NextDelay(attempts)
	availableAt := time.Now().Add(delay)

	fmt.Printf("Worker %d: scheduling retry for task %s (attempt %d/%d) in %v\n", w.ID, t.ID, attempts, maxAttempts, delay)
	if retryErr := w.Repo.ScheduleRetry(ctx, t.ID, availableAt, err.Error()); retryErr != nil {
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
