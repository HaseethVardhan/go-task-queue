package service

import (
	"context"
	"errors"
	"testing"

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
