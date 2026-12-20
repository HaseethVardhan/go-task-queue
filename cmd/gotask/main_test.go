package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/config"
	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/metrics"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
)

type stubQueueStatsProvider struct {
	calls atomic.Int32
	fn    func(ctx context.Context, call int32) (postgres.QueueStats, error)
}

func (s *stubQueueStatsProvider) GetQueueStats(ctx context.Context) (postgres.QueueStats, error) {
	n := s.calls.Add(1)
	return s.fn(ctx, n)
}

func TestRunQueueMetricsRefresher_UpdatesGaugesAndStopsOnCancel(t *testing.T) {
	collector := metrics.New()
	refreshed := make(chan struct{}, 2)

	provider := &stubQueueStatsProvider{
		fn: func(ctx context.Context, call int32) (postgres.QueueStats, error) {
			if call == 1 {
				return postgres.QueueStats{}, errors.New("transient error")
			}
			select {
			case refreshed <- struct{}{}:
			default:
			}
			return postgres.QueueStats{
				Pending:                 5,
				Processing:              2,
				RetryWait:               1,
				OldestPendingAgeSeconds: 18.25,
			}, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		runQueueMetricsRefresher(ctx, provider, collector, 10*time.Millisecond, 50*time.Millisecond)
	}()

	select {
	case <-refreshed:
	case <-time.After(time.Second):
		t.Fatal("queue metrics refresher did not update metrics in time")
	}

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("queue metrics refresher did not stop on context cancellation")
	}

	rec := httptest.NewRecorder()
	collector.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()

	for _, want := range []string{
		`queue_pending_tasks 5`,
		`queue_processing_tasks 2`,
		`queue_retry_wait_tasks 1`,
		`queue_oldest_pending_age_seconds 18.25`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type stubShutdownHandler struct {
	called atomic.Bool
}

func (s *stubShutdownHandler) BeginShutdown() {
	s.called.Store(true)
}

type stubCloser struct {
	closed atomic.Bool
}

func (s *stubCloser) Close() error {
	s.closed.Store(true)
	return nil
}

func TestRunLifecycle_LogsApplicationStartedAndShuttingDown(t *testing.T) {
	var buf syncBuffer
	logger := logging.New(&buf)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	server := &http.Server{
		Addr:    ln.Addr().String(),
		Handler: http.NewServeMux(),
	}
	sh := &stubShutdownHandler{}
	db := &stubCloser{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan int, 1)
	go func() {
		done <- runLifecycle(ctx, cancel, logger, server, ln, sh, nil, nil, db, 5*time.Second)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(buf.String(), "Application started") {
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("Application started not logged in time; got:\n%s", buf.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()

	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exitCode = %d, want 0", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runLifecycle did not exit after cancellation")
	}

	if !sh.called.Load() {
		t.Error("expected BeginShutdown to be called")
	}
	if !db.closed.Load() {
		t.Error("expected db.Close to be called")
	}

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected exactly 2 log lines, got %d:\n%s", len(lines), buf.String())
	}

	var first, second map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatalf("unmarshal line 0: %v", err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatalf("unmarshal line 1: %v", err)
	}

	if first["level"] != "INFO" || first["msg"] != "Application started" {
		t.Errorf("first log = %+v, want INFO Application started", first)
	}
	if second["level"] != "INFO" || second["msg"] != "Application shutting down" {
		t.Errorf("second log = %+v, want INFO Application shutting down", second)
	}
}

func TestInitStorageBackend_Validation(t *testing.T) {
	logger := logging.New(nil)
	collector := metrics.New()

	cfgInvalid := config.Default()
	cfgInvalid.StorageBackend = "unknown"
	if _, _, _, err := initStorageBackend(context.Background(), cfgInvalid, collector, logger); err == nil {
		t.Fatal("expected error for unsupported storage backend")
	}

	cfgMissingPG := config.Default()
	cfgMissingPG.StorageBackend = config.BackendPostgres
	cfgMissingPG.DatabaseURL = ""
	if _, _, _, err := initStorageBackend(context.Background(), cfgMissingPG, collector, logger); err == nil {
		t.Fatal("expected error for empty DATABASE_URL when STORAGE_BACKEND=postgres")
	}
}
