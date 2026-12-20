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
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

const (
	// TaskTypeHashSHA256 is the task type for the CPU-bound SHA-256 workload handler.
	TaskTypeHashSHA256 = "hash.sha256"

	// DefaultCPUHashDuration is the default CPU work duration for SHA-256 hashing tasks.
	DefaultCPUHashDuration = 100 * time.Millisecond

	sha256CheckInterval = 1024
)

var (
	fixedHashInput = []byte("go-task-queue:cpu-workload:sha256:fixed-input")
	hashSink       atomic.Uint64
)

type cpuHashPayload struct {
	DurationMs         *int     `json:"durationMs"`
	FailureProbability *float64 `json:"failureProbability"`
	Permanent          *bool    `json:"permanent"`
}

type cpuHashHandler struct {
	defaultDuration time.Duration
}

// NewCPUHashHandler returns a CPU-intensive task handler that repeatedly chains
// SHA-256 hashes starting from a fixed input for the configured duration.
func NewCPUHashHandler(defaultDuration time.Duration) handler.Handler {
	if defaultDuration <= 0 {
		defaultDuration = DefaultCPUHashDuration
	}
	return cpuHashHandler{defaultDuration: defaultDuration}.Handle
}

func (h cpuHashHandler) Handle(ctx context.Context, t task.Task) error {
	var cfg cpuHashPayload
	if len(t.Payload) > 0 {
		if err := json.Unmarshal(t.Payload, &cfg); err != nil {
			return fmt.Errorf("decode %s payload: %w", TaskTypeHashSHA256, err)
		}
	}

	duration := h.defaultDuration
	if cfg.DurationMs != nil {
		if *cfg.DurationMs < 0 || *cfg.DurationMs > maxDurationMs {
			return fmt.Errorf("invalid durationMs: %dms (must be between 0 and %d)", *cfg.DurationMs, maxDurationMs)
		}
		duration = time.Duration(*cfg.DurationMs) * time.Millisecond
	}

	failureProbability := 0.0
	if cfg.FailureProbability != nil {
		failureProbability = *cfg.FailureProbability
	}
	if failureProbability < 0 || failureProbability > 1 {
		return errors.New("failureProbability must be between 0 and 1")
	}

	if _, _, err := performSHA256Work(ctx, duration); err != nil {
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
// SHA-256 iteration until duration has elapsed or ctx is cancelled.
func performSHA256Work(ctx context.Context, duration time.Duration) ([32]byte, uint64, error) {
	if err := ctx.Err(); err != nil {
		return [32]byte{}, 0, err
	}
	if duration <= 0 {
		return [32]byte{}, 0, nil
	}

	digest := sha256.Sum256(fixedHashInput)
	var iterations uint64 = 1

	start := time.Now()
	for {
		for i := 0; i < sha256CheckInterval; i++ {
			digest = sha256.Sum256(digest[:])
		}
		iterations += sha256CheckInterval

		if err := ctx.Err(); err != nil {
			hashSink.Store(binary.LittleEndian.Uint64(digest[:8]))
			return digest, iterations, err
		}
		if time.Since(start) >= duration {
			break
		}
	}

	// Publish part of the final digest to an atomic sink so the compiler cannot
	// optimize away the chained hash loop.
	hashSink.Store(binary.LittleEndian.Uint64(digest[:8]))
	return digest, iterations, nil
}
