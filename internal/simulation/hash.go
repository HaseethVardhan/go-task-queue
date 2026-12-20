package simulation

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sync/atomic"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

const (
	// TaskTypeHashSHA256 is the task type for the CPU-bound SHA-256 workload handler.
	TaskTypeHashSHA256 = "hash.sha256"

	// DefaultHashIterations is the default fixed number of chained SHA-256 hashes per task.
	DefaultHashIterations = 600_000

	maxHashIterations   = 100_000_000
	sha256CheckInterval = 1024
)

var (
	fixedHashInput = []byte("go-task-queue:cpu-workload:sha256:fixed-input")
	hashSink       atomic.Uint64
)

type cpuHashPayload struct {
	Iterations         *int     `json:"iterations"`
	FailureProbability *float64 `json:"failureProbability"`
	Permanent          *bool    `json:"permanent"`
}

type cpuHashHandler struct {
	defaultIterations int
}

// NewCPUHashHandler returns a CPU-intensive task handler that executes a fixed
// number of chained SHA-256 hashes starting from a fixed input.
func NewCPUHashHandler(defaultIterations int) handler.Handler {
	if defaultIterations <= 0 {
		defaultIterations = DefaultHashIterations
	}
	return cpuHashHandler{defaultIterations: defaultIterations}.Handle
}

func (h cpuHashHandler) Handle(ctx context.Context, t task.Task) error {
	var cfg cpuHashPayload
	if len(t.Payload) > 0 {
		if err := json.Unmarshal(t.Payload, &cfg); err != nil {
			return fmt.Errorf("decode %s payload: %w", TaskTypeHashSHA256, err)
		}
	}

	iterations := h.defaultIterations
	if cfg.Iterations != nil {
		if *cfg.Iterations < 0 || *cfg.Iterations > maxHashIterations {
			return fmt.Errorf("invalid iterations: %d (must be between 0 and %d)", *cfg.Iterations, maxHashIterations)
		}
		iterations = *cfg.Iterations
	}

	failureProbability := 0.0
	if cfg.FailureProbability != nil {
		failureProbability = *cfg.FailureProbability
	}
	if failureProbability < 0 || failureProbability > 1 {
		return errors.New("failureProbability must be between 0 and 1")
	}

	if _, _, err := performSHA256Work(ctx, iterations); err != nil {
		return fmt.Errorf("%s cancelled: %w", TaskTypeHashSHA256, err)
	}

	if rand.Float64() < failureProbability {
		if cfg.Permanent != nil && *cfg.Permanent {
			return task.NewPermanentError(fmt.Errorf("%s: simulated permanent failure", TaskTypeHashSHA256))
		}
		return task.NewRetryableError(fmt.Errorf("%s: simulated execution failure", TaskTypeHashSHA256))
	}

	return nil
}

// performSHA256Work hashes fixedHashInput and feeds each digest into the next
// SHA-256 iteration for the exact requested number of iterations or until ctx is cancelled.
func performSHA256Work(ctx context.Context, iterations int) ([32]byte, int, error) {
	if err := ctx.Err(); err != nil {
		return [32]byte{}, 0, err
	}
	if iterations <= 0 {
		return [32]byte{}, 0, nil
	}

	digest := sha256.Sum256(fixedHashInput)
	done := 1

	for done < iterations {
		batch := sha256CheckInterval
		if remaining := iterations - done; remaining < batch {
			batch = remaining
		}
		for i := 0; i < batch; i++ {
			digest = sha256.Sum256(digest[:])
		}
		done += batch

		if err := ctx.Err(); err != nil {
			hashSink.Store(binary.LittleEndian.Uint64(digest[:8]))
			return digest, done, err
		}
	}

	// Publish part of the final digest to an atomic sink so the compiler cannot
	// optimize away the chained hash loop.
	hashSink.Store(binary.LittleEndian.Uint64(digest[:8]))
	return digest, done, nil
}
