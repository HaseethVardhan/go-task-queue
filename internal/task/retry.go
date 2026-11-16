package task

import (
	"errors"
	"math/rand"
	"sync"
	"time"
)

const (
	// DefaultMaxAttempts is the maximum total executions, including the initial attempt.
	DefaultMaxAttempts = 5
	DefaultBaseDelay   = 100 * time.Millisecond
	DefaultMaxDelay    = 10 * time.Second
)

var (
	ErrRetryable = errors.New("retryable error")
	ErrPermanent = errors.New("permanent error")
)

// RetryableError marks an error as explicitly retryable.
type RetryableError struct {
	Err error
}

func (e *RetryableError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return "retryable error"
}

func (e *RetryableError) Unwrap() error {
	return e.Err
}

func (e *RetryableError) IsRetryable() bool {
	return true
}

func (e *RetryableError) Retryable() bool {
	return true
}

// PermanentError marks an error as permanently failed (non-retryable).
type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return "permanent error"
}

func (e *PermanentError) Unwrap() error {
	return e.Err
}

func (e *PermanentError) IsPermanent() bool {
	return true
}

func (e *PermanentError) Permanent() bool {
	return true
}

// NewRetryableError wraps err as a RetryableError.
func NewRetryableError(err error) error {
	if err == nil {
		return nil
	}
	return &RetryableError{Err: err}
}

// MarkRetryable wraps err as a RetryableError.
func MarkRetryable(err error) error {
	return NewRetryableError(err)
}

// NewPermanentError wraps err as a PermanentError.
func NewPermanentError(err error) error {
	if err == nil {
		return nil
	}
	return &PermanentError{Err: err}
}

// MarkPermanent wraps err as a PermanentError.
func MarkPermanent(err error) error {
	return NewPermanentError(err)
}

// IsRetryable reports whether err is considered retryable.
// An error is retryable if it implements IsRetryable() bool / Retryable() bool (returning true)
// or matches ErrRetryable, and does not indicate permanent failure.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	if IsPermanent(err) {
		return false
	}
	if errors.Is(err, ErrRetryable) {
		return true
	}
	var ir interface{ IsRetryable() bool }
	if errors.As(err, &ir) {
		return ir.IsRetryable()
	}
	var r interface{ Retryable() bool }
	if errors.As(err, &r) {
		return r.Retryable()
	}
	return false
}

// IsPermanent reports whether err is considered permanent (non-retryable).
func IsPermanent(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrPermanent) {
		return true
	}
	var ip interface{ IsPermanent() bool }
	if errors.As(err, &ip) {
		return ip.IsPermanent()
	}
	var p interface{ Permanent() bool }
	if errors.As(err, &p) {
		return p.Permanent()
	}
	return false
}

// RetryPolicy defines backoff settings using exponential backoff with decorrelated jitter.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	Rand        *rand.Rand
	randMu      *sync.Mutex
	IsRetryable func(error) bool
}

// DefaultRetryPolicy provides sensible defaults with max_attempts = 5.
var DefaultRetryPolicy = RetryPolicy{
	MaxAttempts: DefaultMaxAttempts,
	BaseDelay:   DefaultBaseDelay,
	MaxDelay:    DefaultMaxDelay,
}

// NewRetryPolicy creates a RetryPolicy with custom parameters.
func NewRetryPolicy(maxAttempts int, baseDelay, maxDelay time.Duration, r *rand.Rand) RetryPolicy {
	var mu *sync.Mutex
	if r != nil {
		mu = &sync.Mutex{}
	}
	return RetryPolicy{
		MaxAttempts: maxAttempts,
		BaseDelay:   baseDelay,
		MaxDelay:    maxDelay,
		Rand:        r,
		randMu:      mu,
	}
}

// NextDelay calculates the retry delay using decorrelated jitter:
// sleep = min(cap, rand(base, prev_sleep * 3))
// For attempt = 1, prev_sleep is BaseDelay.
// For subsequent attempts, prev_sleep advances through the sequence.
func (p RetryPolicy) NextDelay(attempt int) time.Duration {
	base := p.BaseDelay
	if base <= 0 {
		base = DefaultBaseDelay
	}
	capDelay := p.MaxDelay
	if capDelay <= 0 {
		capDelay = DefaultMaxDelay
	}
	if capDelay < base {
		capDelay = base
	}

	if attempt <= 0 {
		attempt = 1
	}

	sleep := base
	for i := 0; i < attempt; i++ {
		upper := sleep * 3
		if upper > capDelay {
			upper = capDelay
		}
		sleep = p.randomBetween(base, upper)
	}

	return sleep
}

func (p RetryPolicy) randomBetween(minVal, maxVal time.Duration) time.Duration {
	if maxVal <= minVal {
		return minVal
	}
	diff := maxVal - minVal
	var n int64
	if p.Rand != nil {
		if p.randMu != nil {
			p.randMu.Lock()
			n = p.Rand.Int63n(int64(diff) + 1)
			p.randMu.Unlock()
		} else {
			n = p.Rand.Int63n(int64(diff) + 1)
		}
	} else {
		n = rand.Int63n(int64(diff) + 1)
	}
	return minVal + time.Duration(n)
}
