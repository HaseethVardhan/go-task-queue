package simulation

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type memoryEmailRecorder struct {
	mu      sync.Mutex
	records map[string]string // idempotencyKey -> taskID
	calls   int
	err     error
}

func newMemoryEmailRecorder() *memoryEmailRecorder {
	return &memoryEmailRecorder{
		records: make(map[string]string),
	}
}

func (m *memoryEmailRecorder) RecordEmailDelivery(ctx context.Context, taskID, idempotencyKey string, payload json.RawMessage) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++

	if m.err != nil {
		return false, m.err
	}

	if _, exists := m.records[idempotencyKey]; exists {
		return false, nil
	}
	m.records[idempotencyKey] = taskID
	return true, nil
}

func (m *memoryEmailRecorder) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.records)
}

func (m *memoryEmailRecorder) hasKey(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.records[key]
	return ok
}

func TestEmailSend_IdempotencyKeyDerivationAndDuplicateNoOp(t *testing.T) {
	rec := newMemoryEmailRecorder()
	reg := handler.NewRegistry()
	if err := RegisterHandlers(reg, rec); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}

	h, err := reg.Get("email.send")
	if err != nil {
		t.Fatalf("Get(email.send) error = %v", err)
	}

	// Falls back to task.ID when payload idempotencyKey is omitted.
	err = h(context.Background(), task.Task{
		ID:      "task-fallback-1",
		Type:    "email.send",
		Payload: json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0}`),
	})
	if err != nil {
		t.Fatalf("first Handle() error = %v", err)
	}
	if !rec.hasKey("task-fallback-1") {
		t.Fatal("expected delivery recorded under task.ID")
	}

	// Uses explicit payload idempotencyKey when provided, and skips duplicate cleanly.
	t1 := task.Task{
		ID:      "task-explicit-1",
		Type:    "email.send",
		Payload: json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0,"idempotencyKey":"op-email-42"}`),
	}
	t2 := task.Task{
		ID:      "task-explicit-2",
		Type:    "email.send",
		Payload: json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0,"idempotencyKey":"op-email-42"}`),
	}

	if err := h(context.Background(), t1); err != nil {
		t.Fatalf("t1 Handle() error = %v", err)
	}
	if err := h(context.Background(), t2); err != nil {
		t.Fatalf("t2 Handle() error = %v, want nil on duplicate", err)
	}

	if !rec.hasKey("op-email-42") {
		t.Fatal("expected delivery recorded under explicit idempotencyKey")
	}
	if rec.count() != 2 {
		t.Errorf("recorded deliveries = %d, want 2", rec.count())
	}
	if rec.calls != 3 {
		t.Errorf("recorder calls = %d, want 3", rec.calls)
	}
}

func TestEmailSend_RetryAfterRecordedDeliveryDoesNotDuplicate(t *testing.T) {
	rec := newMemoryEmailRecorder()
	reg := handler.NewRegistry()
	if err := RegisterHandlers(reg, rec); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}

	h, err := reg.Get("email.send")
	if err != nil {
		t.Fatalf("Get(email.send) error = %v", err)
	}

	// Attempt 1 records delivery, then simulates a retryable execution failure.
	failTask := task.Task{
		ID:      "task-retry-email-1",
		Type:    "email.send",
		Payload: json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0,"failureProbability":1.0}`),
	}
	if err := h(context.Background(), failTask); !task.IsRetryable(err) {
		t.Fatalf("attempt 1 error = %v, want retryable error", err)
	}

	// Attempt 2 succeeds; duplicate delivery record is prevented.
	retryTask := task.Task{
		ID:      "task-retry-email-1",
		Type:    "email.send",
		Payload: json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0,"failureProbability":0.0}`),
	}
	if err := h(context.Background(), retryTask); err != nil {
		t.Fatalf("attempt 2 error = %v", err)
	}

	if rec.count() != 1 {
		t.Errorf("recorded deliveries = %d, want 1", rec.count())
	}
}

func TestEmailSend_ConcurrentExecutionSingleDelivery(t *testing.T) {
	rec := newMemoryEmailRecorder()
	reg := handler.NewRegistry()
	if err := RegisterHandlers(reg, rec); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}

	h, err := reg.Get("email.send")
	if err != nil {
		t.Fatalf("Get(email.send) error = %v", err)
	}

	const workers = 10
	var wg sync.WaitGroup
	var errCount atomic.Int32
	start := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			err := h(context.Background(), task.Task{
				ID:      "task-concurrent-email",
				Type:    "email.send",
				Payload: json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0}`),
			})
			if err != nil {
				errCount.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()

	if errCount.Load() != 0 {
		t.Errorf("unexpected handler errors = %d", errCount.Load())
	}
	if rec.count() != 1 {
		t.Errorf("recorded deliveries = %d, want 1", rec.count())
	}
}

func TestEmailSend_RecorderErrorPropagates(t *testing.T) {
	rec := newMemoryEmailRecorder()
	rec.err = errors.New("db write failed")
	reg := handler.NewRegistry()
	if err := RegisterHandlers(reg, rec); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}

	h, _ := reg.Get("email.send")
	err := h(context.Background(), task.Task{
		ID:      "task-err",
		Type:    "email.send",
		Payload: json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0}`),
	})
	if !errors.Is(err, rec.err) {
		t.Fatalf("error = %v, want %v", err, rec.err)
	}
}

func TestOtherHandlers_DoNotRecordEmailDeliveries(t *testing.T) {
	rec := newMemoryEmailRecorder()
	reg := handler.NewRegistry()
	if err := RegisterHandlers(reg, rec); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}

	for _, taskType := range []string{"report.generate", "image.process"} {
		h, err := reg.Get(taskType)
		if err != nil {
			t.Fatalf("Get(%s) error = %v", taskType, err)
		}
		if err := h(context.Background(), task.Task{
			ID:      "task-" + taskType,
			Type:    taskType,
			Payload: json.RawMessage(`{"minDurationMs":0,"maxDurationMs":0}`),
		}); err != nil {
			t.Fatalf("%s Handle() error = %v", taskType, err)
		}
	}

	if rec.calls != 0 {
		t.Errorf("recorder calls = %d, want 0", rec.calls)
	}
}
