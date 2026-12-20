package simulation

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

func TestPerformSHA256Work_ChainsExactIterations(t *testing.T) {
	for _, target := range []int{1, 1024, 2500} {
		digest, done, err := performSHA256Work(context.Background(), target)
		if err != nil {
			t.Fatalf("performSHA256Work(%d) error = %v", target, err)
		}
		if done != target {
			t.Fatalf("done = %d, want %d", done, target)
		}

		// Independently replay the chained SHA-256 calculation from fixedHashInput
		// to prove every iteration consumed the previous digest.
		want := sha256.Sum256(fixedHashInput)
		for i := 1; i < target; i++ {
			want = sha256.Sum256(want[:])
		}
		if digest != want {
			t.Fatalf("final digest mismatch after %d iterations: got %x, want %x", target, digest, want)
		}
	}
}

func TestPerformSHA256Work_RespectsCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, iterations, err := performSHA256Work(ctx, maxHashIterations)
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

func TestRegisterHandlers_IncludesHashSHA256Default600k(t *testing.T) {
	rec := newMemoryEmailRecorder()
	reg := handler.NewRegistry()
	if err := RegisterHandlers(reg, rec); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}

	h, err := reg.Get(TaskTypeHashSHA256)
	if err != nil {
		t.Fatalf("Get(%s) error = %v", TaskTypeHashSHA256, err)
	}

	err = h(context.Background(), task.Task{
		ID:      "task-hash-default",
		Type:    TaskTypeHashSHA256,
		Payload: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if rec.calls != 0 {
		t.Errorf("email recorder calls = %d, want 0", rec.calls)
	}
}

func TestRegisterHandlersWithOptions_CustomHashIterations(t *testing.T) {
	const customIterations = 2500

	reg := handler.NewRegistry()
	if err := RegisterHandlersWithOptions(reg, nil, Options{
		HashIterations: customIterations,
	}); err != nil {
		t.Fatalf("RegisterHandlersWithOptions() error = %v", err)
	}

	h, err := reg.Get(TaskTypeHashSHA256)
	if err != nil {
		t.Fatalf("Get(%s) error = %v", TaskTypeHashSHA256, err)
	}

	if err := h(context.Background(), task.Task{
		ID:   "task-hash-custom",
		Type: TaskTypeHashSHA256,
	}); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}

	want := sha256.Sum256(fixedHashInput)
	for i := 1; i < customIterations; i++ {
		want = sha256.Sum256(want[:])
	}
	if got, wantSink := hashSink.Load(), binary.LittleEndian.Uint64(want[:8]); got != wantSink {
		t.Errorf("hashSink = %d, want %d for %d iterations", got, wantSink, customIterations)
	}
}

func TestCPUHashHandler_PayloadValidationAndFailures(t *testing.T) {
	h := NewCPUHashHandler(1000)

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

	t.Run("negative iterations", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "neg-iterations",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{"iterations":-1}`),
		})
		if err == nil {
			t.Fatal("expected error for negative iterations")
		}
	})

	t.Run("excessive iterations", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "too-many",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{"iterations":100000001}`),
		})
		if err == nil {
			t.Fatal("expected error for iterations above maxHashIterations")
		}
	})

	t.Run("invalid failureProbability", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "bad-prob",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{"iterations":0,"failureProbability":1.5}`),
		})
		if err == nil {
			t.Fatal("expected error for failureProbability > 1")
		}
	})

	t.Run("retryable failure", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "retry-fail",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{"iterations":100,"failureProbability":1.0}`),
		})
		if !task.IsRetryable(err) {
			t.Fatalf("error = %v, want retryable error", err)
		}
	})

	t.Run("permanent failure", func(t *testing.T) {
		err := h(context.Background(), task.Task{
			ID:      "perm-fail",
			Type:    TaskTypeHashSHA256,
			Payload: json.RawMessage(`{"iterations":100,"failureProbability":1.0,"permanent":true}`),
		})
		if !task.IsPermanent(err) {
			t.Fatalf("error = %v, want permanent error", err)
		}
	})
}

func TestCPUHashHandler_ConcurrentExecution(t *testing.T) {
	h := NewCPUHashHandler(5000)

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
