package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type mockSubmitter struct {
	submitFunc func(ctx context.Context, t task.Task) (task.Task, bool, error)
}

func (m *mockSubmitter) Submit(ctx context.Context, t task.Task) (task.Task, bool, error) {
	return m.submitFunc(ctx, t)
}

type mockGetter struct{}

func (m *mockGetter) GetByID(ctx context.Context, id string) (task.Task, error) {
	return task.Task{}, sql.ErrNoRows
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
}
