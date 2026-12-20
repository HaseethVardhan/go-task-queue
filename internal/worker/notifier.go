package worker

import (
	"context"
	"sync/atomic"
	"time"
)

// Notifier coordinates low-overhead wakeups between task producers and idle workers.
// It pairs a monotonic sequence counter with an atomic waiter count so notifications
// happening concurrently with ClaimNext are never lost and busy workers do not accumulate
// stale wakeup tokens.
type Notifier struct {
	seq     atomic.Uint64
	waiters atomic.Int64
	wakeCh  chan struct{}
}

// NewNotifier creates a Notifier with capacity buffered wakeup slots.
func NewNotifier(capacity int) *Notifier {
	if capacity <= 0 {
		capacity = 64
	}
	return &Notifier{
		wakeCh: make(chan struct{}, capacity),
	}
}

// Seq returns the current notification sequence number.
func (n *Notifier) Seq() uint64 {
	if n == nil {
		return 0
	}
	return n.seq.Load()
}

// Notify wakes at most one idle worker if any are currently waiting.
func (n *Notifier) Notify() {
	if n == nil {
		return
	}
	n.seq.Add(1)
	if n.waiters.Load() > 0 {
		select {
		case n.wakeCh <- struct{}{}:
		default:
		}
	}
}

// Wait blocks until a notification arrives, a notification occurred since seenSeq,
// timeout elapses, or ctx is cancelled.
// The second return value is true when woken by a notification rather than timeout.
func (n *Notifier) Wait(ctx context.Context, seenSeq uint64, timeout time.Duration) (cont bool, notified bool) {
	return n.WaitWithTimer(ctx, seenSeq, nil, timeout)
}

// WaitWithTimer behaves like Wait while reusing timer when non-nil.
func (n *Notifier) WaitWithTimer(ctx context.Context, seenSeq uint64, timer *time.Timer, timeout time.Duration) (cont bool, notified bool) {
	if n == nil {
		return sleepWithTimer(ctx, timer, timeout), false
	}

	n.waiters.Add(1)
	defer n.waiters.Add(-1)

	if n.seq.Load() != seenSeq {
		return ctx.Err() == nil, true
	}

	if timer == nil {
		timer = time.NewTimer(timeout)
	} else {
		timer.Reset(timeout)
	}
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false, false
	case <-n.wakeCh:
		return true, true
	case <-timer.C:
		return true, false
	}
}
