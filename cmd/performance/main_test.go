package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseFlags(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		cfg, err := parseFlags(nil, io.Discard)
		if err != nil {
			t.Fatalf("parseFlags() error = %v", err)
		}
		if cfg.tasks != 1000 {
			t.Errorf("tasks = %d, want 1000", cfg.tasks)
		}
		if cfg.baseURL != "http://localhost:8080" {
			t.Errorf("baseURL = %q, want http://localhost:8080", cfg.baseURL)
		}
	})

	t.Run("custom valid flags strip trailing slash", func(t *testing.T) {
		cfg, err := parseFlags([]string{"-tasks", "250", "-url", "http://127.0.0.1:9090/", "-type", "hash.sha256"}, io.Discard)
		if err != nil {
			t.Fatalf("parseFlags() error = %v", err)
		}
		if cfg.tasks != 250 {
			t.Errorf("tasks = %d, want 250", cfg.tasks)
		}
		if cfg.baseURL != "http://127.0.0.1:9090" {
			t.Errorf("baseURL = %q, want http://127.0.0.1:9090", cfg.baseURL)
		}
		if cfg.taskType != "hash.sha256" {
			t.Errorf("taskType = %q, want hash.sha256", cfg.taskType)
		}
	})

	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "zero tasks", args: []string{"-tasks", "0"}},
		{name: "negative tasks", args: []string{"-tasks", "-3"}},
		{name: "empty url", args: []string{"-url", ""}},
		{name: "empty type", args: []string{"-type", "   "}},
		{name: "missing scheme", args: []string{"-url", "localhost:8080"}},
		{name: "unsupported scheme", args: []string{"-url", "ftp://localhost:8080"}},
		{name: "query string in base url", args: []string{"-url", "http://localhost:8080?foo=bar"}},
		{name: "fragment in base url", args: []string{"-url", "http://localhost:8080#frag"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseFlags(tc.args, io.Discard); err == nil {
				t.Fatalf("parseFlags(%v) expected error, got nil", tc.args)
			}
		})
	}
}

func TestRunBenchmark_SubmitsPollsAndBoundsConcurrency(t *testing.T) {
	const (
		totalTasks     = 30
		maxConcurrency = 4
	)

	var (
		mu             sync.Mutex
		idempotencySet = make(map[string]struct{})
		taskPolls      = make(map[string]int)
		nextID         atomic.Int64
		inFlight       atomic.Int32
		maxInFlight    atomic.Int32
	)

	trackInFlight := func() func() {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		return func() {
			inFlight.Add(-1)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		done := trackInFlight()
		defer done()

		// Slight delay so concurrent requests overlap and concurrency bound is exercised.
		time.Sleep(2 * time.Millisecond)

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/tasks":
			key := r.Header.Get("Idempotency-Key")
			if key == "" {
				http.Error(w, "missing Idempotency-Key", http.StatusBadRequest)
				return
			}

			var req struct {
				Type    string          `json:"type"`
				Payload json.RawMessage `json:"payload"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			if req.Type != defaultTaskType {
				http.Error(w, "unexpected task type", http.StatusBadRequest)
				return
			}

			idNum := nextID.Add(1)
			id := fmt.Sprintf("task_%03d", idNum)

			mu.Lock()
			if _, dup := idempotencySet[key]; dup {
				mu.Unlock()
				http.Error(w, "duplicate idempotency key", http.StatusConflict)
				return
			}
			idempotencySet[key] = struct{}{}
			taskPolls[id] = 0
			mu.Unlock()

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(submitResponse{
				ID:     id,
				Status: "pending",
			})

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/tasks/"):
			id := strings.TrimPrefix(r.URL.Path, "/tasks/")

			mu.Lock()
			polls, ok := taskPolls[id]
			if ok {
				polls++
				taskPolls[id] = polls
			}
			mu.Unlock()

			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}

			status := "processing"
			if polls == 1 {
				status = "pending"
			} else if polls >= 3 {
				if strings.HasSuffix(id, "0") {
					status = statusFailed
				} else {
					status = statusCompleted
				}
			}

			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(taskStatusResponse{
				ID:     id,
				Status: status,
			})

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config{
		tasks:        totalTasks,
		baseURL:      srv.URL,
		concurrency:  maxConcurrency,
		pollInterval: 5 * time.Millisecond,
	}

	res, err := runBenchmark(context.Background(), newHTTPClient(cfg.concurrency), cfg)
	if err != nil {
		t.Fatalf("runBenchmark() error = %v", err)
	}

	if res.submitted != totalTasks {
		t.Errorf("submitted = %d, want %d", res.submitted, totalTasks)
	}
	// task_010, task_020, task_030 fail (3); remaining 27 complete.
	if res.completed != 27 {
		t.Errorf("completed = %d, want 27", res.completed)
	}
	if res.failed != 3 {
		t.Errorf("failed = %d, want 3", res.failed)
	}
	if res.submissionTime <= 0 {
		t.Errorf("submissionTime = %v, want > 0", res.submissionTime)
	}
	if res.totalTime < res.submissionTime {
		t.Errorf("totalTime (%v) < submissionTime (%v)", res.totalTime, res.submissionTime)
	}
	if got := maxInFlight.Load(); got > maxConcurrency {
		t.Errorf("maxInFlight = %d, exceeded concurrency limit %d", got, maxConcurrency)
	}
}

func TestRunBenchmark_SubmissionError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "server error", http.StatusInternalServerError)
	}))
	defer srv.Close()

	cfg := config{
		tasks:        5,
		baseURL:      srv.URL,
		concurrency:  2,
		pollInterval: 5 * time.Millisecond,
	}

	_, err := runBenchmark(context.Background(), newHTTPClient(cfg.concurrency), cfg)
	if err == nil {
		t.Fatal("runBenchmark() expected error on HTTP 500, got nil")
	}
}

func TestRunBenchmark_PollError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/tasks" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(submitResponse{ID: "task_1", Status: "pending"})
			return
		}
		http.Error(w, "task not found", http.StatusNotFound)
	}))
	defer srv.Close()

	cfg := config{
		tasks:        2,
		baseURL:      srv.URL,
		concurrency:  2,
		pollInterval: 5 * time.Millisecond,
	}

	_, err := runBenchmark(context.Background(), newHTTPClient(cfg.concurrency), cfg)
	if err == nil {
		t.Fatal("runBenchmark() expected error when polling returns 404, got nil")
	}
}

func TestRunBenchmark_ContextCanceledDuringPolling(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/tasks" {
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(submitResponse{ID: "task_pending", Status: "pending"})
			return
		}
		_ = json.NewEncoder(w).Encode(taskStatusResponse{ID: "task_pending", Status: "pending"})
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Millisecond)
	defer cancel()

	cfg := config{
		tasks:        1,
		baseURL:      srv.URL,
		concurrency:  1,
		pollInterval: 10 * time.Millisecond,
	}

	_, err := runBenchmark(ctx, newHTTPClient(cfg.concurrency), cfg)
	if err == nil {
		t.Fatal("runBenchmark() expected error on context cancellation, got nil")
	}
}

func TestPrintResults(t *testing.T) {
	t.Run("formats measurements and throughput", func(t *testing.T) {
		var buf bytes.Buffer
		printResults(&buf, results{
			submitted:      1000,
			completed:      998,
			failed:         2,
			submissionTime: 420 * time.Millisecond,
			totalTime:      35400 * time.Millisecond,
		})

		out := buf.String()
		for _, want := range []string{
			"Performance Test Results",
			"Tasks submitted:       1000",
			"Tasks completed:       998",
			"Tasks failed:          2",
			"Submission time:       0.42 seconds",
			"Total execution time:  35.40 seconds (from submission start until all tasks finish)",
			"Throughput:            28.19 tasks/sec",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("output missing %q\nfull output:\n%s", want, out)
			}
		}
	})

	t.Run("zero total duration prints zero throughput", func(t *testing.T) {
		var buf bytes.Buffer
		printResults(&buf, results{
			submitted: 1,
			completed: 1,
			totalTime: 0,
		})

		if !strings.Contains(buf.String(), "Throughput:            0.00 tasks/sec") {
			t.Errorf("expected 0.00 tasks/sec, got:\n%s", buf.String())
		}
	})
}
