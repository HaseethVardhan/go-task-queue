package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/metrics"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type mockSubmitter struct {
	submitFunc func(ctx context.Context, t task.Task) (task.Task, bool, error)
}

func (m *mockSubmitter) Submit(ctx context.Context, t task.Task) (task.Task, bool, error) {
	return m.submitFunc(ctx, t)
}

type mockGetter struct {
	getByIDFunc       func(ctx context.Context, id string) (task.Task, error)
	listFailedFunc    func(ctx context.Context, limit, offset int) ([]task.Task, error)
	getFailedByIDFunc func(ctx context.Context, id string) (task.Task, error)
	retryFailedFunc   func(ctx context.Context, id string) (task.Task, error)
}

func (m *mockGetter) GetByID(ctx context.Context, id string) (task.Task, error) {
	if m.getByIDFunc != nil {
		return m.getByIDFunc(ctx, id)
	}
	return task.Task{}, task.ErrTaskNotFound
}

func (m *mockGetter) ListFailed(ctx context.Context, limit, offset int) ([]task.Task, error) {
	if m.listFailedFunc != nil {
		return m.listFailedFunc(ctx, limit, offset)
	}
	return []task.Task{}, nil
}

func (m *mockGetter) GetFailedByID(ctx context.Context, id string) (task.Task, error) {
	if m.getFailedByIDFunc != nil {
		return m.getFailedByIDFunc(ctx, id)
	}
	return task.Task{}, task.ErrTaskNotFound
}

func (m *mockGetter) RetryFailed(ctx context.Context, id string) (task.Task, error) {
	if m.retryFailedFunc != nil {
		return m.retryFailedFunc(ctx, id)
	}
	return task.Task{}, task.ErrTaskNotFound
}

func TestSubmitTask_RequiresIdempotencyKey(t *testing.T) {
	called := false
	h := NewHandler(&mockSubmitter{
		submitFunc: func(ctx context.Context, tk task.Task) (task.Task, bool, error) {
			called = true
			return tk, true, nil
		},
	}, &mockGetter{})

	mux := http.NewServeMux()
	h.RegisterRoutes(mux)

	for _, key := range []string{"", "   "} {
		req := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewBufferString(`{"type":"email.send","payload":{}}`))
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Errorf("key=%q status = %d, want %d", key, rec.Code, http.StatusBadRequest)
		}
	}

	if called {
		t.Fatal("expected Submit not to be called when Idempotency-Key is missing or blank")
	}
}

func TestSubmitTask_IdempotencyResponses(t *testing.T) {
	t.Run("new key returns 202 Accepted", func(t *testing.T) {
		var receivedKey string
		h := NewHandler(&mockSubmitter{
			submitFunc: func(ctx context.Context, tk task.Task) (task.Task, bool, error) {
				receivedKey = tk.IdempotencyKey
				tk.Status = task.StatusPending
				return tk, true, nil
			},
		}, &mockGetter{})

		mux := http.NewServeMux()
		h.RegisterRoutes(mux)

		req := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewBufferString(`{"type":"email.send","payload":{"to":"a@b.com"}}`))
		req.Header.Set("Idempotency-Key", "req-key-1")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusAccepted)
		}
		if receivedKey != "req-key-1" {
			t.Errorf("received IdempotencyKey = %q, want req-key-1", receivedKey)
		}

		var resp submitTaskResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.ID == "" || resp.Status != task.StatusPending {
			t.Errorf("response = %+v, want non-empty ID and status pending", resp)
		}
	})

	t.Run("duplicate key returns 200 OK with existing task", func(t *testing.T) {
		h := NewHandler(&mockSubmitter{
			submitFunc: func(ctx context.Context, tk task.Task) (task.Task, bool, error) {
				return task.Task{
					ID:     "task_existing_123",
					Status: task.StatusCompleted,
				}, false, nil
			},
		}, &mockGetter{})

		mux := http.NewServeMux()
		h.RegisterRoutes(mux)

		req := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewBufferString(`{"type":"email.send","payload":{"to":"a@b.com"}}`))
		req.Header.Set("Idempotency-Key", "req-key-1")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
		}

		var resp submitTaskResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.ID != "task_existing_123" || resp.Status != task.StatusCompleted {
			t.Errorf("response = %+v, want task_existing_123 / completed", resp)
		}
	})

	t.Run("reused key with different payload returns 409 Conflict", func(t *testing.T) {
		h := NewHandler(&mockSubmitter{
			submitFunc: func(ctx context.Context, tk task.Task) (task.Task, bool, error) {
				return task.Task{}, false, task.ErrIdempotencyConflict
			},
		}, &mockGetter{})

		mux := http.NewServeMux()
		h.RegisterRoutes(mux)

		req := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewBufferString(`{"type":"email.send","payload":{"to":"other@b.com"}}`))
		req.Header.Set("Idempotency-Key", "req-key-1")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusConflict)
		}
	})
}

func TestHandler_BeginShutdown_RejectsNewTasksAndAllowsReads(t *testing.T) {
	submitCalled := false
	h := NewHandler(&mockSubmitter{
		submitFunc: func(ctx context.Context, tk task.Task) (task.Task, bool, error) {
			submitCalled = true
			return tk, true, nil
		},
	}, &mockGetter{})

	mux := http.NewServeMux()
	h.RegisterRoutes(mux)

	h.BeginShutdown()

	postReq := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewBufferString(`{"type":"email.send","payload":{}}`))
	postReq.Header.Set("Idempotency-Key", "req-shutdown-1")
	postRec := httptest.NewRecorder()
	mux.ServeHTTP(postRec, postReq)

	if postRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST /tasks status = %d, want %d", postRec.Code, http.StatusServiceUnavailable)
	}
	if submitCalled {
		t.Fatal("expected Submit not to be called during shutdown")
	}

	getReq := httptest.NewRequest(http.MethodGet, "/tasks/task-123", nil)
	getRec := httptest.NewRecorder()
	mux.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusNotFound {
		t.Fatalf("GET /tasks/{id} status = %d, want %d", getRec.Code, http.StatusNotFound)
	}

	healthReq := httptest.NewRequest(http.MethodGet, "/health", nil)
	healthRec := httptest.NewRecorder()
	mux.ServeHTTP(healthRec, healthReq)
	if healthRec.Code != http.StatusOK {
		t.Fatalf("GET /health status = %d, want %d", healthRec.Code, http.StatusOK)
	}

	dlqListReq := httptest.NewRequest(http.MethodGet, "/dlq", nil)
	dlqListRec := httptest.NewRecorder()
	mux.ServeHTTP(dlqListRec, dlqListReq)
	if dlqListRec.Code != http.StatusOK {
		t.Fatalf("GET /dlq status = %d, want %d", dlqListRec.Code, http.StatusOK)
	}

	dlqRetryReq := httptest.NewRequest(http.MethodPost, "/dlq/task-123/retry", nil)
	dlqRetryRec := httptest.NewRecorder()
	mux.ServeHTTP(dlqRetryRec, dlqRetryReq)
	if dlqRetryRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST /dlq/{id}/retry status = %d, want %d", dlqRetryRec.Code, http.StatusServiceUnavailable)
	}
}

func TestDLQEndpoints(t *testing.T) {
	errMsg := "boom"
	failedAt := time.Now().UTC().Truncate(time.Second)

	t.Run("GET /dlq lists failed tasks with default and explicit pagination", func(t *testing.T) {
		var gotLimit, gotOffset int
		h := NewHandler(&mockSubmitter{}, &mockGetter{
			listFailedFunc: func(ctx context.Context, limit, offset int) ([]task.Task, error) {
				gotLimit = limit
				gotOffset = offset
				return []task.Task{{
					ID:            "task-dlq-1",
					Type:          "email.send",
					Status:        task.StatusFailed,
					Attempts:      5,
					LastError:     &errMsg,
					LastAttemptAt: &failedAt,
				}}, nil
			},
		})
		mux := http.NewServeMux()
		h.RegisterRoutes(mux)

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/dlq", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /dlq status = %d, want %d", rec.Code, http.StatusOK)
		}
		if gotLimit != defaultDLQLimit || gotOffset != 0 {
			t.Errorf("default pagination = (%d, %d), want (%d, 0)", gotLimit, gotOffset, defaultDLQLimit)
		}

		rec2 := httptest.NewRecorder()
		mux.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/dlq?limit=10&offset=20", nil))
		if rec2.Code != http.StatusOK {
			t.Fatalf("GET /dlq?limit=10&offset=20 status = %d, want %d", rec2.Code, http.StatusOK)
		}
		if gotLimit != 10 || gotOffset != 20 {
			t.Errorf("explicit pagination = (%d, %d), want (10, 20)", gotLimit, gotOffset)
		}

		var tasks []task.Task
		if err := json.Unmarshal(rec2.Body.Bytes(), &tasks); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if len(tasks) != 1 || tasks[0].ID != "task-dlq-1" {
			t.Errorf("tasks = %+v, want 1 item task-dlq-1", tasks)
		}
	})

	t.Run("GET /dlq validates limit and offset", func(t *testing.T) {
		h := NewHandler(&mockSubmitter{}, &mockGetter{})
		mux := http.NewServeMux()
		h.RegisterRoutes(mux)

		for _, path := range []string{"/dlq?limit=0", "/dlq?limit=abc", "/dlq?limit=1001", "/dlq?offset=-1", "/dlq?offset=xyz"} {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusBadRequest {
				t.Errorf("GET %s status = %d, want %d", path, rec.Code, http.StatusBadRequest)
			}
		}
	})

	t.Run("GET /dlq/{id} returns failed task or 404", func(t *testing.T) {
		h := NewHandler(&mockSubmitter{}, &mockGetter{
			getFailedByIDFunc: func(ctx context.Context, id string) (task.Task, error) {
				if id == "task-dlq-1" {
					return task.Task{ID: id, Status: task.StatusFailed, LastError: &errMsg}, nil
				}
				return task.Task{}, task.ErrTaskNotFound
			},
		})
		mux := http.NewServeMux()
		h.RegisterRoutes(mux)

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/dlq/task-dlq-1", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /dlq/task-dlq-1 status = %d, want %d", rec.Code, http.StatusOK)
		}

		recMissing := httptest.NewRecorder()
		mux.ServeHTTP(recMissing, httptest.NewRequest(http.MethodGet, "/dlq/missing", nil))
		if recMissing.Code != http.StatusNotFound {
			t.Fatalf("GET /dlq/missing status = %d, want %d", recMissing.Code, http.StatusNotFound)
		}
	})

	t.Run("POST /dlq/{id}/retry handles success, 404, 409, and 500", func(t *testing.T) {
		h := NewHandler(&mockSubmitter{}, &mockGetter{
			retryFailedFunc: func(ctx context.Context, id string) (task.Task, error) {
				switch id {
				case "task-dlq-1":
					return task.Task{
						ID:            id,
						Status:        task.StatusPending,
						Attempts:      0,
						LastError:     &errMsg,
						LastAttemptAt: &failedAt,
					}, nil
				case "task-non-failed":
					return task.Task{}, task.ErrTaskNotFailed
				case "task-db-err":
					return task.Task{}, errors.New("db error")
				default:
					return task.Task{}, task.ErrTaskNotFound
				}
			},
		})
		mux := http.NewServeMux()
		h.RegisterRoutes(mux)

		recOK := httptest.NewRecorder()
		mux.ServeHTTP(recOK, httptest.NewRequest(http.MethodPost, "/dlq/task-dlq-1/retry", nil))
		if recOK.Code != http.StatusOK {
			t.Fatalf("POST /dlq/task-dlq-1/retry status = %d, want %d", recOK.Code, http.StatusOK)
		}
		var retried task.Task
		if err := json.Unmarshal(recOK.Body.Bytes(), &retried); err != nil {
			t.Fatalf("decode retry response: %v", err)
		}
		if retried.Status != task.StatusPending || retried.Attempts != 0 || retried.LastError == nil || *retried.LastError != errMsg {
			t.Errorf("retried task = %+v, want pending with attempts=0 and preserved last_error", retried)
		}

		recConflict := httptest.NewRecorder()
		mux.ServeHTTP(recConflict, httptest.NewRequest(http.MethodPost, "/dlq/task-non-failed/retry", nil))
		if recConflict.Code != http.StatusConflict {
			t.Fatalf("POST /dlq/task-non-failed/retry status = %d, want %d", recConflict.Code, http.StatusConflict)
		}

		recNotFound := httptest.NewRecorder()
		mux.ServeHTTP(recNotFound, httptest.NewRequest(http.MethodPost, "/dlq/task-missing/retry", nil))
		if recNotFound.Code != http.StatusNotFound {
			t.Fatalf("POST /dlq/task-missing/retry status = %d, want %d", recNotFound.Code, http.StatusNotFound)
		}

		recErr := httptest.NewRecorder()
		mux.ServeHTTP(recErr, httptest.NewRequest(http.MethodPost, "/dlq/task-db-err/retry", nil))
		if recErr.Code != http.StatusInternalServerError {
			t.Fatalf("POST /dlq/task-db-err/retry status = %d, want %d", recErr.Code, http.StatusInternalServerError)
		}
	})
}

func TestHandler_MetricsEndpoint(t *testing.T) {
	collector := metrics.New()
	collector.TaskSubmitted("email.send")
	collector.SetQueueStats(3, 1, 2, 4.5)

	h := NewHandler(&mockSubmitter{}, &mockGetter{}).WithMetricsHandler(collector.Handler())
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want %d", rec.Code, http.StatusOK)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`tasks_submitted_total{task_type="email.send"} 1`,
		`queue_pending_tasks 3`,
		`queue_processing_tasks 1`,
		`queue_retry_wait_tasks 2`,
		`queue_oldest_pending_age_seconds 4.5`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /metrics missing %q\nbody:\n%s", want, body)
		}
	}

	h.BeginShutdown()
	shutdownRec := httptest.NewRecorder()
	mux.ServeHTTP(shutdownRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if shutdownRec.Code != http.StatusOK {
		t.Fatalf("GET /metrics during shutdown status = %d, want %d", shutdownRec.Code, http.StatusOK)
	}
}

func TestHandler_CustomLimitsAndServerConfig(t *testing.T) {
	t.Run("custom DLQ default and max limits", func(t *testing.T) {
		var gotLimit int
		h := NewHandler(&mockSubmitter{}, &mockGetter{
			listFailedFunc: func(ctx context.Context, limit, offset int) ([]task.Task, error) {
				gotLimit = limit
				return []task.Task{}, nil
			},
		}).WithDLQLimits(10, 25)

		mux := http.NewServeMux()
		h.RegisterRoutes(mux)

		recDefault := httptest.NewRecorder()
		mux.ServeHTTP(recDefault, httptest.NewRequest(http.MethodGet, "/dlq", nil))
		if recDefault.Code != http.StatusOK || gotLimit != 10 {
			t.Fatalf("GET /dlq code=%d limit=%d, want 200 and 10", recDefault.Code, gotLimit)
		}

		recTooLarge := httptest.NewRecorder()
		mux.ServeHTTP(recTooLarge, httptest.NewRequest(http.MethodGet, "/dlq?limit=26", nil))
		if recTooLarge.Code != http.StatusBadRequest {
			t.Fatalf("GET /dlq?limit=26 status = %d, want %d", recTooLarge.Code, http.StatusBadRequest)
		}
	})

	t.Run("custom max request body bytes", func(t *testing.T) {
		h := NewHandler(&mockSubmitter{
			submitFunc: func(ctx context.Context, tk task.Task) (task.Task, bool, error) {
				return tk, true, nil
			},
		}, &mockGetter{}).WithMaxRequestBodyBytes(32)

		mux := http.NewServeMux()
		h.RegisterRoutes(mux)

		req := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewBufferString(`{"type":"email.send","payload":{"data":"this exceeds thirty two bytes"}}`))
		req.Header.Set("Idempotency-Key", "body-limit-key")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("oversized body status = %d, want %d", rec.Code, http.StatusBadRequest)
		}
	})

	t.Run("NewServerWithConfig applies defaults and overrides", func(t *testing.T) {
		srvDefault := NewServerWithConfig(http.NewServeMux(), ServerConfig{})
		if srvDefault.Addr != ":8080" || srvDefault.ReadHeaderTimeout != 5*time.Second {
			t.Fatalf("default server = (%q, %v), want (:8080, 5s)", srvDefault.Addr, srvDefault.ReadHeaderTimeout)
		}

		srvCustom := NewServerWithConfig(http.NewServeMux(), ServerConfig{
			Addr:              "127.0.0.1:9999",
			ReadHeaderTimeout: 12 * time.Second,
		})
		if srvCustom.Addr != "127.0.0.1:9999" || srvCustom.ReadHeaderTimeout != 12*time.Second {
			t.Fatalf("custom server = (%q, %v), want (127.0.0.1:9999, 12s)", srvCustom.Addr, srvCustom.ReadHeaderTimeout)
		}
	})

	t.Run("health includes backend when configured", func(t *testing.T) {
		h := NewHandler(&mockSubmitter{}, &mockGetter{}).WithBackend("redis")
		mux := http.NewServeMux()
		h.RegisterRoutes(mux)

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /health status = %d, want %d", rec.Code, http.StatusOK)
		}
		var resp map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode /health: %v", err)
		}
		if resp["status"] != "ok" || resp["backend"] != "redis" {
			t.Errorf("/health = %+v, want status=ok backend=redis", resp)
		}
	})
}
