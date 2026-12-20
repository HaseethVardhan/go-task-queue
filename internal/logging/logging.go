package logging

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"
)

// Standardized structured log field keys.
const (
	FieldTaskID     = "task_id"
	FieldTaskType   = "task_type"
	FieldWorkerID   = "worker_id"
	FieldAttempt    = "attempt"
	FieldDurationMs = "duration_ms"
	FieldError      = "error"
)

// ParseLevel parses a textual log level (debug, info, warn/warning, error).
func ParseLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid log level %q", raw)
	}
}

// New returns a JSON structured logger at INFO level writing to w (defaults to os.Stdout).
func New(w io.Writer) *slog.Logger {
	return NewWithLevel(w, slog.LevelInfo)
}

// NewWithLevel returns a JSON structured logger at the specified level writing to w (defaults to os.Stdout).
func NewWithLevel(w io.Writer, level slog.Level) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
	}))
}

const (
	defaultAsyncFlushInterval = 20 * time.Millisecond
	defaultAsyncBatchBytes    = 32 * 1024
)

// AsyncWriter batches writes in memory and flushes them to out on a background
// goroutine so producers do not block on synchronous stdout/file syscalls.
type AsyncWriter struct {
	mu           sync.Mutex
	outMu        sync.Mutex
	out          io.Writer
	buf          bytes.Buffer
	swap         bytes.Buffer
	batchBytes   int
	flushCh      chan struct{}
	stopCh       chan struct{}
	doneCh       chan struct{}
	closed       bool
	closeOnce    sync.Once
	lastFlushErr error
}

// NewAsyncWriter wraps out (defaulting to os.Stdout) in a batched background writer.
func NewAsyncWriter(out io.Writer) *AsyncWriter {
	if out == nil {
		out = os.Stdout
	}
	w := &AsyncWriter{
		out:        out,
		batchBytes: defaultAsyncBatchBytes,
		flushCh:    make(chan struct{}, 1),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
	go w.run(defaultAsyncFlushInterval)
	return w
}

// Write appends p to the in-memory buffer and triggers an async flush when full.
func (w *AsyncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		w.outMu.Lock()
		n, err := w.out.Write(p)
		w.outMu.Unlock()
		return n, err
	}
	n, err := w.buf.Write(p)
	shouldFlush := w.buf.Len() >= w.batchBytes
	w.mu.Unlock()

	if shouldFlush {
		select {
		case w.flushCh <- struct{}{}:
		default:
		}
	}
	return n, err
}

// Close flushes all buffered bytes and stops the background flusher.
func (w *AsyncWriter) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		w.mu.Unlock()
		close(w.stopCh)
		<-w.doneCh
	})
	return w.lastFlushErr
}

func (w *AsyncWriter) run(interval time.Duration) {
	defer close(w.doneCh)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-w.stopCh:
			w.flushOnce()
			return
		case <-w.flushCh:
			w.flushOnce()
		case <-ticker.C:
			w.flushOnce()
		}
	}
}

func (w *AsyncWriter) flushOnce() {
	w.mu.Lock()
	if w.buf.Len() == 0 {
		w.mu.Unlock()
		return
	}
	w.buf, w.swap = w.swap, w.buf
	w.buf.Reset()
	w.mu.Unlock()

	w.outMu.Lock()
	if _, err := w.out.Write(w.swap.Bytes()); err != nil {
		w.lastFlushErr = err
	}
	w.outMu.Unlock()
	w.swap.Reset()
}
