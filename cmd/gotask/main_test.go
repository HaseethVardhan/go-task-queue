package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
		runQueueMetricsRefresher(ctx, provider, collector, 10*time.Millisecond)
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
