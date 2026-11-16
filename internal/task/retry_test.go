package task

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"
)

type customRetryableErr struct{ msg string }

func (e customRetryableErr) Error() string   { return e.msg }
func (e customRetryableErr) Retryable() bool { return true }

type customPermanentErr struct{ msg string }

func (e customPermanentErr) Error() string   { return e.msg }
func (e customPermanentErr) Permanent() bool { return true }

func TestErrorClassification(t *testing.T) {
	tests := []struct {
		name          string
		err           error
		wantRetry     bool
		wantPermanent bool
	}{
		{
			name:          "nil error",
			err:           nil,
			wantRetry:     false,
			wantPermanent: false,
		},
		{
			name:          "sentinel ErrRetryable",
			err:           ErrRetryable,
			wantRetry:     true,
			wantPermanent: false,
		},
		{
			name:          "wrapped ErrRetryable",
			err:           fmt.Errorf("operation failed: %w", ErrRetryable),
			wantRetry:     true,
			wantPermanent: false,
		},
		{
			name:          "NewRetryableError",
			err:           NewRetryableError(errors.New("connection timeout")),
			wantRetry:     true,
			wantPermanent: false,
		},
		{
			name:          "wrapped NewRetryableError",
			err:           fmt.Errorf("caller: %w", MarkRetryable(errors.New("socket closed"))),
			wantRetry:     true,
			wantPermanent: false,
		},
		{
			name:          "custom Retryable interface",
			err:           customRetryableErr{msg: "network glitch"},
			wantRetry:     true,
			wantPermanent: false,
		},
		{
			name:          "sentinel ErrPermanent",
			err:           ErrPermanent,
			wantRetry:     false,
			wantPermanent: true,
		},
		{
			name:          "wrapped ErrPermanent",
			err:           fmt.Errorf("validation: %w", ErrPermanent),
			wantRetry:     false,
			wantPermanent: true,
		},
		{
			name:          "NewPermanentError",
			err:           NewPermanentError(errors.New("invalid payload")),
			wantRetry:     false,
			wantPermanent: true,
		},
		{
			name:          "wrapped NewPermanentError",
			err:           fmt.Errorf("service: %w", MarkPermanent(errors.New("user not found"))),
			wantRetry:     false,
			wantPermanent: true,
		},
		{
			name:          "custom Permanent interface",
			err:           customPermanentErr{msg: "schema mismatch"},
			wantRetry:     false,
			wantPermanent: true,
		},
		{
			name:          "unmarked plain error is not retryable",
			err:           errors.New("generic error"),
			wantRetry:     false,
			wantPermanent: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotRetry := IsRetryable(tt.err)
			if gotRetry != tt.wantRetry {
				t.Errorf("IsRetryable(%v) = %v, want %v", tt.err, gotRetry, tt.wantRetry)
			}
			gotPerm := IsPermanent(tt.err)
			if gotPerm != tt.wantPermanent {
				t.Errorf("IsPermanent(%v) = %v, want %v", tt.err, gotPerm, tt.wantPermanent)
			}
		})
	}
}

func TestRetryPolicy_Defaults(t *testing.T) {
	if DefaultRetryPolicy.MaxAttempts != 5 {
		t.Errorf("expected DefaultRetryPolicy.MaxAttempts == 5, got %d", DefaultRetryPolicy.MaxAttempts)
	}
	if DefaultRetryPolicy.BaseDelay <= 0 {
		t.Errorf("expected BaseDelay > 0, got %v", DefaultRetryPolicy.BaseDelay)
	}
	if DefaultRetryPolicy.MaxDelay <= DefaultRetryPolicy.BaseDelay {
		t.Errorf("expected MaxDelay > BaseDelay, got BaseDelay=%v, MaxDelay=%v", DefaultRetryPolicy.BaseDelay, DefaultRetryPolicy.MaxDelay)
	}
}

func TestRetryPolicy_NextDelay_BoundsAndJitter(t *testing.T) {
	base := 50 * time.Millisecond
	maxDelay := 500 * time.Millisecond
	r := rand.New(rand.NewSource(42))
	policy := NewRetryPolicy(5, base, maxDelay, r)

	// Check that delays for attempts are within bounds [base, maxDelay]
	for attempt := 1; attempt <= 10; attempt++ {
		for sample := 0; sample < 20; sample++ {
			d := policy.NextDelay(attempt)
			if d < base {
				t.Fatalf("attempt %d sample %d: delay %v < base %v", attempt, sample, d, base)
			}
			if d > maxDelay {
				t.Fatalf("attempt %d sample %d: delay %v > maxDelay %v", attempt, sample, d, maxDelay)
			}
		}
	}
}

func TestRetryPolicy_NextDelay_DecorrelatedJitterProgression(t *testing.T) {
	base := 10 * time.Millisecond
	maxDelay := 10 * time.Second
	r := rand.New(rand.NewSource(99))
	policy := NewRetryPolicy(5, base, maxDelay, r)

	// Over many samples, average delay should increase across attempts
	var sumAttempt1, sumAttempt4 time.Duration
	const samples = 200

	for i := 0; i < samples; i++ {
		sumAttempt1 += policy.NextDelay(1)
		sumAttempt4 += policy.NextDelay(4)
	}

	avg1 := sumAttempt1 / samples
	avg4 := sumAttempt4 / samples

	if avg4 <= avg1 {
		t.Errorf("expected avg delay on attempt 4 (%v) to exceed attempt 1 (%v)", avg4, avg1)
	}
}

func TestRetryPolicy_NextDelay_EdgeCases(t *testing.T) {
	policy := RetryPolicy{
		MaxAttempts: 5,
		BaseDelay:   0, // Should fallback to default
		MaxDelay:    0,
	}

	d0 := policy.NextDelay(0)
	if d0 < DefaultBaseDelay || d0 > DefaultMaxDelay {
		t.Errorf("attempt 0 delay %v out of default bounds", d0)
	}

	dNeg := policy.NextDelay(-5)
	if dNeg < DefaultBaseDelay || dNeg > DefaultMaxDelay {
		t.Errorf("negative attempt delay %v out of default bounds", dNeg)
	}
}
