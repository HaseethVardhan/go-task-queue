package metrics_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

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
	c.ObserveDBOperationDuration("create_or_get", 12*time.Millisecond)
	c.ObserveDBOperationPhaseDuration("create_or_get", "conn_acquire", 100*time.Microsecond)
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
		`db_operation_duration_seconds_count{operation="create_or_get",phase="total"} 1`,
		`db_operation_duration_seconds_count{operation="create_or_get",phase="conn_acquire"} 1`,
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
	nilCollector.ObserveDBOperationDuration("claim_next", time.Second)
	nilCollector.ObserveDBOperationPhaseDuration("claim_next", "query_exec", time.Second)
	nilCollector.WithDBStats(nil)
	nilCollector.WithPGStatActivity(nil)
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
	c.ObserveDBOperationDuration("complete", -2*time.Second)
	c.ObserveDBOperationPhaseDuration("complete", "conn_acquire", -1*time.Millisecond)
	c.ObserveDBOperationDuration("", time.Second)
	c.ObserveDBOperationPhaseDuration("complete", "", time.Second)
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
	if !strings.Contains(body, `db_operation_duration_seconds_sum{operation="complete",phase="total"} 0`) {
		t.Errorf("expected negative db operation duration to clamp to 0, got:\n%s", body)
	}
	if !strings.Contains(body, `db_operation_duration_seconds_sum{operation="complete",phase="conn_acquire"} 0`) {
		t.Errorf("expected negative db operation phase duration to clamp to 0, got:\n%s", body)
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

type noopConnector struct{}

func (noopConnector) Connect(context.Context) (driver.Conn, error) { return noopConn{}, nil }
func (noopConnector) Driver() driver.Driver                        { return nil }

type noopConn struct {
	rows [][]driver.Value
}

func (noopConn) Prepare(string) (driver.Stmt, error) { return nil, nil }
func (noopConn) Close() error                        { return nil }
func (noopConn) Begin() (driver.Tx, error)           { return nil, nil }
func (c noopConn) QueryContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	return &stubRows{data: c.rows}, nil
}

type stubConnector struct {
	rows [][]driver.Value
}

func (s stubConnector) Connect(context.Context) (driver.Conn, error) {
	return noopConn{rows: s.rows}, nil
}
func (stubConnector) Driver() driver.Driver { return nil }

type stubRows struct {
	data [][]driver.Value
	idx  int
}

func (r *stubRows) Columns() []string {
	return []string{"state", "wait_event_type", "wait_event", "count"}
}
func (r *stubRows) Close() error { return nil }
func (r *stubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func TestCollector_WithDBStats_ExposesPoolMetricsIdempotently(t *testing.T) {
	db := sql.OpenDB(noopConnector{})
	defer db.Close()
	db.SetMaxOpenConns(25)

	c := metrics.New().WithDBStats(nil).WithDBStats(db).WithDBStats(db)

	rec := httptest.NewRecorder()
	c.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want %d", rec.Code, http.StatusOK)
	}

	body := rec.Body.String()
	for _, want := range []string{
		`go_sql_max_open_connections{db_name="gotask"} 25`,
		`go_sql_open_connections{db_name="gotask"}`,
		`go_sql_in_use_connections{db_name="gotask"}`,
		`go_sql_idle_connections{db_name="gotask"}`,
		`go_sql_wait_count_total{db_name="gotask"}`,
		`go_sql_wait_duration_seconds_total{db_name="gotask"}`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
}

func TestCollector_WithPGStatActivity_ExposesSessionWaitMetrics(t *testing.T) {
	db := sql.OpenDB(stubConnector{
		rows: [][]driver.Value{
			{"active", "", "", int64(4)},
			{"active", "Lock", "tuple", int64(2)},
			{"idle", "Client", "ClientRead", int64(19)},
		},
	})
	defer db.Close()

	c := metrics.New().WithPGStatActivity(nil).WithPGStatActivity(db).WithPGStatActivity(db)

	rec := httptest.NewRecorder()
	c.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want %d", rec.Code, http.StatusOK)
	}

	body := rec.Body.String()
	for _, want := range []string{
		`pg_stat_activity_sessions{state="active",wait_event="",wait_event_type=""} 4`,
		`pg_stat_activity_sessions{state="active",wait_event="tuple",wait_event_type="Lock"} 2`,
		`pg_stat_activity_sessions{state="idle",wait_event="ClientRead",wait_event_type="Client"} 19`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
}

func TestCollector_WithRedisPoolStats_ExposesMetricsIdempotently(t *testing.T) {
	client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:0"})
	defer client.Close()

	c := metrics.New().WithRedisPoolStats(nil).WithRedisPoolStats(client).WithRedisPoolStats(client)

	rec := httptest.NewRecorder()
	c.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want %d", rec.Code, http.StatusOK)
	}

	body := rec.Body.String()
	for _, want := range []string{
		`redis_pool_hits_total`,
		`redis_pool_misses_total`,
		`redis_pool_timeouts_total`,
		`redis_pool_total_connections`,
		`redis_pool_idle_connections`,
		`redis_pool_stale_connections_total`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
}
