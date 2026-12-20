package simulation

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

func TestPerformSHA256Work_ChainsHashesForDuration(t *testing.T) {
	const target = 20 * time.Millisecond

	start := time.Now()
	digest, iterations, err := performSHA256Work(context.Background(), target)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("performSHA256Work() error = %v", err)
	}
	if elapsed < target {
		t.Fatalf("elapsed = %v, want >= %v", elapsed, target)
	}
	if iterations < 2 {
		t.Fatalf("iterations = %d, want >= 2", iterations)
	}

	// Independently replay the chained SHA-256 calculation from fixedHashInput
	// to prove every iteration consumed the previous digest.
	want := sha256.Sum256(fixedHashInput)
	for i := uint64(1); i < iterations; i++ {
		want = sha256.Sum256(want[:])
	}
	if digest != want {
		t.Fatalf("final digest mismatch after %d iterations: got %x, want %x", iterations, digest, want)
	}
}

func TestPerformSHA256Work_RespectsCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, iterations, err := performSHA256Work(ctx, 5*time.Second)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("performSHA256Work() error = %v, want context.DeadlineExceeded", err)
	}
	if iterations == 0 {
		t.Fatal("expected at least one batch of SHA-256 iterations before cancellation")
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("cancellation took too long: %v", elapsed)
	}
}

func TestRegisterHandlers_IncludesHashSHA256Default100ms(t *testing.T) {
	rec := newMemoryEmailRecorder()
	reg := handler.NewRegistry()
	if err := RegisterHandlers(reg, rec); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}

	h, err := reg.Get(TaskTypeHashSHA256)
	if err != nil {
		t.Fatalf("Get(%s) error = %v", TaskTypeHashSHA256, err)
	}

	start := time.Now()
	err = h(context.Background(), task.Task{
		ID:      "task-hash-default",
		Type:    TaskTypeHashSHA256,
		Payload: json.RawMessage(`{}`),
	})
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if elapsed < DefaultCPUHashDuration {
		t.Errorf("elapsed = %v, want >= %v", elapsed, DefaultCPUHashDuration)
	}
	if rec.calls != 0 {
		t.Errorf("email recorder calls = %d, want 0", rec.calls)
	}
}

func TestRegisterHandlersWithOptions_CustomCPUDuration(t *testing.T) {
	reg := handler.NewRegistry()
	if err := RegisterHandlersWithOptions(reg, nil, Options{
		CPUHashDuration: 25 * time.Millisecond,
	}); err != nil {
		t.Fatalf("RegisterHandlersWithOptions() error = %v", err)
	}

	h, err := reg.Get(TaskTypeHashSHA256)
	if err != nil {
		t.Fatalf("Get(%s) error = %v", TaskTypeHashSHA256, err)
	}

	start := time.Now()
	if err := h(context.Background(), task.Task{
		ID:   "task-hash-custom",
		Type: TaskTypeHashSHA256,
	}); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if elapsed := time.Since(start); elapsed < 25*time.Millisecond {
		t.Errorf("elapsed = %v, want >= 25ms", elapsed)
	}
}

func TestCPUHashHandler_PayloadValidationAndFailures(t *testing.T) {
	h := NewCPUHashHandler(10 * time.Millisecond)

	t.Run("invalid json", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "bad-json",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{bad`),
		})
		if err == nil {
			t.Fatal("expected error for invalid JSON payload")
		}
	})

	t.Run("negative durationMs", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "neg-duration",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{"durationMs":-1}`),
		})
		if err == nil {
			t.Fatal("expected error for negative durationMs")
		}
	})

	t.Run("excessive durationMs", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "too-long",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{"durationMs":60001}`),
		})
		if err == nil {
			t.Fatal("expected error for durationMs above maxDurationMs")
		}
	})

	t.Run("invalid failureProbability", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "bad-prob",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{"durationMs":0,"failureProbability":1.5}`),
		})
		if err == nil {
			t.Fatal("expected error for failureProbability > 1")
		}
	})

	t.Run("retryable failure", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "retry-fail",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{"durationMs":5,"failureProbability":1.0}`),
		})
		if !task.IsRetryable(err) {
			t.Fatalf("error = %v, want retryable error", err)
		}
	})

	t.Run("permanent failure", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "perm-fail",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{"durationMs":5,"failureProbability":1.0,"permanent":true}`),
		})
		if !task.IsPermanent(err) {
			t.Fatalf("error = %v, want permanent error", err)
		}
	})
}

func TestCPUHashHandler_ConcurrentExecution(t *testing.T) {
	h := NewCPUHashHandler(15 * time.Millisecond)

	const workers = 4
	var wg sync.WaitGroup
	var errCount atomic.Int32
	start := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := h(context.Background(), task.Task{
				ID:   "concurrent-hash",
				Type: TaskTypeHashSHA256,
			}); err != nil {
				errCount.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()

	if errCount.Load() != 0 {
		t.Errorf("unexpected errors = %d, want 0", errCount.Load())
	}
}
