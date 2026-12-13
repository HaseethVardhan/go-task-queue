package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/api"
	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/metrics"
	"github.com/HaseethVardhan/go-task-queue/internal/service"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
	"github.com/HaseethVardhan/go-task-queue/internal/worker"
)

func TestObservability_EndToEndMetricsExposure(t *testing.T) {
	db := openTestDB(t)
	collector := metrics.New()
	repo := postgres.NewTaskRepository(db).WithMetrics(collector)

	mux := http.NewServeMux()
	svc := service.NewTaskService(repo).WithMetrics(collector)
	apiHandler := api.NewHandler(svc, repo).WithMetricsHandler(collector.Handler())
	apiHandler.RegisterRoutes(mux)

	now := time.Now().UnixNano()
	okKey := fmt.Sprintf("metrics-e2e-ok-%d", now)
	retryKey := fmt.Sprintf("metrics-e2e-retry-%d", now)

	// Submit two tasks (plus one duplicate idempotency key that must not double-count).
	code1, okTaskID := submitTaskViaAPI(t, mux, okKey, "metrics.ok", json.RawMessage(`{"x":1}`))
	if code1 != http.StatusAccepted {
		t.Fatalf("submit ok task status = %d, want 202", code1)
	}
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, okTaskID)
	})

	dupCode, _ := submitTaskViaAPI(t, mux, okKey, "metrics.ok", json.RawMessage(`{"x":1}`))
	if dupCode != http.StatusOK {
		t.Fatalf("duplicate submit status = %d, want 200", dupCode)
	}

	code2, retryTaskID := submitTaskViaAPI(t, mux, retryKey, "metrics.retryfail", json.RawMessage(`{"x":2}`))
	if code2 != http.StatusAccepted {
		t.Fatalf("submit retry task status = %d, want 202", code2)
	}
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, retryTaskID)
	})

	// Refresh queue gauges before worker processes tasks.
	stats, err := repo.GetQueueStats(context.Background())
	if err != nil {
		t.Fatalf("GetQueueStats() error = %v", err)
	}
	collector.SetQueueStats(stats.Pending, stats.Processing, stats.RetryWait, stats.OldestPendingAgeSeconds)

	reg := handler.NewRegistry()
	if err := reg.Register("metrics.ok", func(ctx context.Context, tk task.Task) error {
		return nil
	}); err != nil {
		t.Fatalf("register metrics.ok: %v", err)
	}
	var attempts atomic.Int32
	if err := reg.Register("metrics.retryfail", func(ctx context.Context, tk task.Task) error {
		if attempts.Add(1) == 1 {
			return task.NewRetryableError(errors.New("transient"))
		}
		return task.NewPermanentError(errors.New("permanent"))
	}); err != nil {
		t.Fatalf("register metrics.retryfail: %v", err)
	}

	wCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w := worker.New(1, repo, reg).
		WithWorkerID("metrics-e2e-worker").
		WithRetryPolicy(task.RetryPolicy{
			MaxAttempts: 5,
			BaseDelay:   5 * time.Millisecond,
			MaxDelay:    10 * time.Millisecond,
		}).
		WithMetrics(collector)

	done := runWorkerUntilStopped(wCtx, w)
	waitForTaskStatus(t, repo, okTaskID, task.StatusCompleted, 4*time.Second)
	waitForTaskStatus(t, repo, retryTaskID, task.StatusFailed, 4*time.Second)
	cancel()
	<-done

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}

	body := rec.Body.String()
	expected := []string{
		`tasks_submitted_total{task_type="metrics.ok"} 1`,
		`tasks_submitted_total{task_type="metrics.retryfail"} 1`,
		`tasks_completed_total{task_type="metrics.ok"} 1`,
		`tasks_retried_total{task_type="metrics.retryfail"} 1`,
		`tasks_failed_total{task_type="metrics.retryfail"} 1`,
		`task_execution_duration_seconds_count{task_type="metrics.ok"} 1`,
		`task_execution_duration_seconds_count{task_type="metrics.retryfail"} 2`,
		`queue_pending_tasks 2`,
		`workers_busy 0`,
		`worker_lease_recoveries_total 0`,
	}
	for _, want := range expected {
		if !strings.Contains(body, want) {
			t.Errorf("GET /metrics missing %q\nbody:\n%s", want, body)
		}
	}
}
