package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type mockTaskRepository struct {
	createOrGetFunc func(context.Context, task.Task) (task.Task, bool, error)
	called          bool
	created         task.Task
}

func (m *mockTaskRepository) CreateOrGet(
	ctx context.Context,
	t task.Task,
) (task.Task, bool, error) {
	m.called = true
	m.created = t

	if m.createOrGetFunc != nil {
		return m.createOrGetFunc(ctx, t)
	}

	t.Status = task.StatusPending
	return t, true, nil
}

func TestTaskService_Submit_Success(t *testing.T) {
	repo := &mockTaskRepository{}
	svc := NewTaskService(repo)

	input := task.Task{
		ID:             "task-001",
		Type:           "email",
		Payload:        []byte(`{"to":"test@example.com"}`),
		IdempotencyKey: "idem-001",
	}

	got, created, err := svc.Submit(context.Background(), input)
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}

	if !created {
		t.Fatal("expected created = true")
	}

	if !repo.called {
		t.Fatal("expected repository CreateOrGet to be called")
	}

	if got.ID != input.ID {
		t.Errorf("returned ID = %q, want %q", got.ID, input.ID)
	}

	if repo.created.Type != input.Type {
		t.Errorf("created type = %q, want %q", repo.created.Type, input.Type)
	}
}

func TestTaskService_Submit_DuplicateReturnsExisting(t *testing.T) {
	existing := task.Task{
		ID:             "task-existing",
		Type:           "email",
		Payload:        []byte(`{"to":"test@example.com"}`),
		IdempotencyKey: "idem-dup",
		Status:         task.StatusCompleted,
	}

	repo := &mockTaskRepository{
		createOrGetFunc: func(context.Context, task.Task) (task.Task, bool, error) {
			return existing, false, nil
		},
	}
	svc := NewTaskService(repo)

	got, created, err := svc.Submit(context.Background(), task.Task{
		ID:             "task-new",
		Type:           "email",
		Payload:        []byte(`{"to":"test@example.com"}`),
		IdempotencyKey: "idem-dup",
	})
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}

	if created {
		t.Fatal("expected created = false for duplicate submission")
	}
	if got.ID != existing.ID || got.Status != existing.Status {
		t.Errorf("got = (%q, %q), want (%q, %q)", got.ID, got.Status, existing.ID, existing.Status)
	}
}

func TestTaskService_Submit_IdempotencyConflict(t *testing.T) {
	repo := &mockTaskRepository{
		createOrGetFunc: func(context.Context, task.Task) (task.Task, bool, error) {
			return task.Task{}, false, task.ErrIdempotencyConflict
		},
	}
	svc := NewTaskService(repo)

	_, _, err := svc.Submit(context.Background(), task.Task{
		ID:             "task-conflict",
		Type:           "email",
		IdempotencyKey: "idem-conflict",
	})
	if !errors.Is(err, task.ErrIdempotencyConflict) {
		t.Errorf("Submit() error = %v, want %v", err, task.ErrIdempotencyConflict)
	}
}

func TestTaskService_Submit_EmptyID(t *testing.T) {
	repo := &mockTaskRepository{}
	svc := NewTaskService(repo)

	_, _, err := svc.Submit(context.Background(), task.Task{
		Type: "email",
	})

	if !errors.Is(err, ErrInvalidTaskID) {
		t.Errorf("Submit() error = %v, want %v", err, ErrInvalidTaskID)
	}

	if repo.called {
		t.Fatal("repository should not be called for an invalid task ID")
	}
}

func TestTaskService_Submit_EmptyType(t *testing.T) {
	repo := &mockTaskRepository{}
	svc := NewTaskService(repo)

	_, _, err := svc.Submit(context.Background(), task.Task{
		ID: "task-002",
	})

	if !errors.Is(err, ErrInvalidTaskType) {
		t.Errorf("Submit() error = %v, want %v", err, ErrInvalidTaskType)
	}

	if repo.called {
		t.Fatal("repository should not be called for an invalid task type")
	}
}

func TestTaskService_Submit_RepositoryError(t *testing.T) {
	expectedErr := errors.New("database unavailable")

	repo := &mockTaskRepository{
		createOrGetFunc: func(context.Context, task.Task) (task.Task, bool, error) {
			return task.Task{}, false, expectedErr
		},
	}
	svc := NewTaskService(repo)

	_, _, err := svc.Submit(context.Background(), task.Task{
		ID:   "task-003",
		Type: "email",
	})

	if !errors.Is(err, expectedErr) {
		t.Errorf("Submit() error = %v, want wrapped error %v", err, expectedErr)
	}
}

func TestTaskService_Submit_CancelledContext(t *testing.T) {
	repo := &mockTaskRepository{}
	svc := NewTaskService(repo)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := svc.Submit(ctx, task.Task{
		ID:   "task-004",
		Type: "email",
	})

	if !errors.Is(err, context.Canceled) {
		t.Errorf("Submit() error = %v, want %v", err, context.Canceled)
	}

	if repo.called {
		t.Fatal("repository should not be called with a cancelled context")
	}
}

type mockServiceMetrics struct {
	submitted []string
}

func (m *mockServiceMetrics) TaskSubmitted(taskType string) {
	m.submitted = append(m.submitted, taskType)
}

func TestTaskService_Submit_MetricsRecordedOnlyOnNewCreation(t *testing.T) {
	t.Run("new task increments tasks_submitted_total", func(t *testing.T) {
		m := &mockServiceMetrics{}
		repo := &mockTaskRepository{}
		svc := NewTaskService(repo).WithMetrics(m)

		_, created, err := svc.Submit(context.Background(), task.Task{
			ID:             "task-m-1",
			Type:           "email.send",
			IdempotencyKey: "idem-m-1",
		})
		if err != nil || !created {
			t.Fatalf("Submit() created=%v err=%v", created, err)
		}
		if len(m.submitted) != 1 || m.submitted[0] != "email.send" {
			t.Errorf("submitted metrics = %v, want ['email.send']", m.submitted)
		}
	})

	t.Run("idempotent duplicate does not increment tasks_submitted_total", func(t *testing.T) {
		m := &mockServiceMetrics{}
		repo := &mockTaskRepository{
			createOrGetFunc: func(context.Context, task.Task) (task.Task, bool, error) {
				return task.Task{ID: "existing", Type: "email.send", Status: task.StatusPending}, false, nil
			},
		}
		svc := NewTaskService(repo).WithMetrics(m)

		_, created, err := svc.Submit(context.Background(), task.Task{
			ID:             "task-m-2",
			Type:           "email.send",
			IdempotencyKey: "idem-m-dup",
		})
		if err != nil || created {
			t.Fatalf("Submit() created=%v err=%v", created, err)
		}
		if len(m.submitted) != 0 {
			t.Errorf("expected no submitted metrics for duplicate, got %v", m.submitted)
		}
	})

	t.Run("repository error does not increment tasks_submitted_total", func(t *testing.T) {
		m := &mockServiceMetrics{}
		repo := &mockTaskRepository{
			createOrGetFunc: func(context.Context, task.Task) (task.Task, bool, error) {
				return task.Task{}, false, errors.New("db failure")
			},
		}
		svc := NewTaskService(repo).WithMetrics(m)

		_, _, err := svc.Submit(context.Background(), task.Task{
			ID:   "task-m-3",
			Type: "email.send",
		})
		if err == nil {
			t.Fatal("expected error from Submit()")
		}
		if len(m.submitted) != 0 {
			t.Errorf("expected no submitted metrics on error, got %v", m.submitted)
		}
	})
}

func TestTaskService_Submit_LogsOnlyOnNewCreation(t *testing.T) {
	t.Run("new task logs Task submitted at INFO", func(t *testing.T) {
		var buf bytes.Buffer
		logger := logging.New(&buf)
		svc := NewTaskService(&mockTaskRepository{}).WithLogger(logger)

		_, created, err := svc.Submit(context.Background(), task.Task{
			ID:             "task-log-1",
			Type:           "email.send",
			IdempotencyKey: "idem-log-1",
		})
		if err != nil || !created {
			t.Fatalf("Submit() created=%v err=%v", created, err)
		}

		var entry map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry); err != nil {
			t.Fatalf("unmarshal log: %v\nraw: %s", err, buf.String())
		}
		if entry["level"] != "INFO" || entry["msg"] != "Task submitted" {
			t.Errorf("unexpected log header: %+v", entry)
		}
		if entry[logging.FieldTaskID] != "task-log-1" || entry[logging.FieldTaskType] != "email.send" {
			t.Errorf("unexpected fields: %+v", entry)
		}
		if _, hasWorker := entry[logging.FieldWorkerID]; hasWorker {
			t.Errorf("task submission should not include worker_id: %+v", entry)
		}
	})

	t.Run("idempotent duplicate does not log", func(t *testing.T) {
		var buf bytes.Buffer
		logger := logging.New(&buf)
		repo := &mockTaskRepository{
			createOrGetFunc: func(context.Context, task.Task) (task.Task, bool, error) {
				return task.Task{ID: "existing", Type: "email.send", Status: task.StatusPending}, false, nil
			},
		}
		svc := NewTaskService(repo).WithLogger(logger)

		_, created, err := svc.Submit(context.Background(), task.Task{
			ID:             "task-log-2",
			Type:           "email.send",
			IdempotencyKey: "idem-log-dup",
		})
		if err != nil || created {
			t.Fatalf("Submit() created=%v err=%v", created, err)
		}
		if buf.Len() != 0 {
			t.Errorf("expected no log on duplicate submission, got: %s", buf.String())
		}
	})
}

type mockNotifier struct {
	calls int
}

func (m *mockNotifier) Notify() {
	m.calls++
}

func TestTaskService_Submit_NotifiesOnlyOnNewCreation(t *testing.T) {
	n := &mockNotifier{}
	svc := NewTaskService(&mockTaskRepository{}).WithNotifier(n)

	if _, created, err := svc.Submit(context.Background(), task.Task{
		ID:             "task-n-1",
		Type:           "email.send",
		IdempotencyKey: "idem-n-1",
	}); err != nil || !created {
		t.Fatalf("Submit() created=%v err=%v", created, err)
	}
	if n.calls != 1 {
		t.Errorf("notifier calls = %d, want 1", n.calls)
	}

	dupSvc := NewTaskService(&mockTaskRepository{
		createOrGetFunc: func(context.Context, task.Task) (task.Task, bool, error) {
			return task.Task{ID: "existing", Type: "email.send", Status: task.StatusPending}, false, nil
		},
	}).WithNotifier(n)
	if _, created, err := dupSvc.Submit(context.Background(), task.Task{
		ID:             "task-n-2",
		Type:           "email.send",
		IdempotencyKey: "idem-n-dup",
	}); err != nil || created {
		t.Fatalf("dup Submit() created=%v err=%v", created, err)
	}
	if n.calls != 1 {
		t.Errorf("notifier calls after duplicate = %d, want 1", n.calls)
	}
}
