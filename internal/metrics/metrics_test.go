package metrics_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/metrics"
)

func TestCollector_RecordsAndExposesAllMetrics(t *testing.T) {
	c := metrics.New()

	c.TaskSubmitted("email.send")
	c.TaskSubmitted("email.send")
	c.TaskCompleted("email.send")
	c.TaskFailed("report.generate")
	c.TaskRetried("image.process")
	c.ObserveTaskDuration("email.send", 250*time.Millisecond)
	c.SetQueueStats(4, 2, 1, 12.5)
	c.WorkerBusyInc()
	c.WorkerBusyInc()
	c.WorkerBusyDec()
	c.WorkerLeaseRecovered()

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	c.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want %d", rec.Code, http.StatusOK)
	}

	body := rec.Body.String()
	expectedSubstrings := []string{
		`tasks_submitted_total{task_type="email.send"} 2`,
		`tasks_completed_total{task_type="email.send"} 1`,
		`tasks_failed_total{task_type="report.generate"} 1`,
		`tasks_retried_total{task_type="image.process"} 1`,
		`task_execution_duration_seconds_count{task_type="email.send"} 1`,
		`queue_pending_tasks 4`,
		`queue_processing_tasks 2`,
		`queue_retry_wait_tasks 1`,
		`queue_oldest_pending_age_seconds 12.5`,
		`workers_busy 1`,
		`worker_lease_recoveries_total 1`,
		`process_cpu_seconds_total`,
		`process_resident_memory_bytes`,
		`go_sched_gomaxprocs_threads`,
	}

	for _, want := range expectedSubstrings {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
}

func TestCollector_ClampsNegativeValuesAndHandlesNilReceiver(t *testing.T) {
	var nilCollector *metrics.Collector
	nilCollector.TaskSubmitted("email.send")
	nilCollector.TaskCompleted("email.send")
	nilCollector.TaskFailed("email.send")
	nilCollector.TaskRetried("email.send")
	nilCollector.ObserveTaskDuration("email.send", time.Second)
	nilCollector.SetQueueStats(1, 1, 1, 1)
	nilCollector.WorkerBusyInc()
	nilCollector.WorkerBusyDec()
	nilCollector.WorkerLeaseRecovered()

	nilRec := httptest.NewRecorder()
	nilCollector.Handler().ServeHTTP(nilRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if nilRec.Code != http.StatusNotFound {
		t.Errorf("nil Collector Handler status = %d, want %d", nilRec.Code, http.StatusNotFound)
	}

	c := metrics.New()
	c.ObserveTaskDuration("email.send", -5*time.Second)
	c.SetQueueStats(0, 0, 0, -3.5)

	rec := httptest.NewRecorder()
	c.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	body := rec.Body.String()
	if !strings.Contains(body, `queue_oldest_pending_age_seconds 0`) {
		t.Errorf("expected negative oldest_pending_age_seconds to clamp to 0, got:\n%s", body)
	}
	if !strings.Contains(body, `task_execution_duration_seconds_sum{task_type="email.send"} 0`) {
		t.Errorf("expected negative duration to clamp to 0, got:\n%s", body)
	}
}

func TestCollector_IndependentRegistriesDoNotConflict(t *testing.T) {
	c1 := metrics.New()
	c2 := metrics.New()

	c1.TaskSubmitted("email.send")

	rec2 := httptest.NewRecorder()
	c2.Handler().ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if strings.Contains(rec2.Body.String(), `tasks_submitted_total{task_type="email.send"} 1`) {
		t.Fatal("expected separate Collector instances to have isolated registries")
	}
}
