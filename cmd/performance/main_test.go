package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mapLookup(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		val, ok := env[key]
		return val, ok
	}
}

func TestParseFlagsAndEnv(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		cfg, err := parseFlags(nil, io.Discard)
		if err != nil {
			t.Fatalf("parseFlags() error = %v", err)
		}
		if cfg.tasks != defaultTaskCount {
			t.Errorf("tasks = %d, want %d", cfg.tasks, defaultTaskCount)
		}
		if cfg.tasksPerSec != 0 {
			t.Errorf("tasksPerSec = %d, want 0", cfg.tasksPerSec)
		}
		if cfg.duration != 0 {
			t.Errorf("duration = %v, want 0", cfg.duration)
		}
		if cfg.failureRate != 0 {
			t.Errorf("failureRate = %v, want 0", cfg.failureRate)
		}
		if cfg.baseURL != "http://localhost:8080" {
			t.Errorf("baseURL = %q, want http://localhost:8080", cfg.baseURL)
		}
		if cfg.taskType != "hash.sha256" {
			t.Errorf("taskType = %q, want hash.sha256", cfg.taskType)
		}
	})

	t.Run("loads env vars and allows flag overrides", func(t *testing.T) {
		env := map[string]string{
			"PERF_TASKS":         "100",
			"PERF_TASKS_PER_SEC": "25",
			"PERF_DURATION":      "4s",
			"PERF_FAILURE_RATE":  "12.5",
			"PERF_URL":           "http://127.0.0.1:8081/",
			"PERF_TASK_TYPE":     "hash.sha256",
			"PERF_CONCURRENCY":   "16",
			"PERF_POLL_INTERVAL": "100ms",
		}
		cfg, err := loadConfig([]string{"-tasks", "250", "-failure-rate", "5"}, mapLookup(env), io.Discard)
		if err != nil {
			t.Fatalf("loadConfig() error = %v", err)
		}
		if cfg.tasks != 250 {
			t.Errorf("tasks = %d, want 250", cfg.tasks)
		}
		if cfg.tasksPerSec != 25 {
			t.Errorf("tasksPerSec = %d, want 25", cfg.tasksPerSec)
		}
		if cfg.duration != 4*time.Second {
			t.Errorf("duration = %v, want 4s", cfg.duration)
		}
		if cfg.failureRate != 5 {
			t.Errorf("failureRate = %v, want 5", cfg.failureRate)
		}
		if cfg.baseURL != "http://127.0.0.1:8081" {
			t.Errorf("baseURL = %q, want http://127.0.0.1:8081", cfg.baseURL)
		}
		if cfg.concurrency != 16 {
			t.Errorf("concurrency = %d, want 16", cfg.concurrency)
		}
		if cfg.pollInterval != 100*time.Millisecond {
			t.Errorf("pollInterval = %v, want 100ms", cfg.pollInterval)
		}
	})

	t.Run("allows zero burst when sustained tasks are configured", func(t *testing.T) {
		cfg, err := loadConfig(nil, mapLookup(map[string]string{
			"PERF_TASKS":         "0",
			"PERF_TASKS_PER_SEC": "10",
			"PERF_DURATION":      "2s",
		}), io.Discard)
		if err != nil {
			t.Fatalf("loadConfig() error = %v", err)
		}
		if cfg.tasks != 0 || cfg.tasksPerSec != 10 || cfg.duration != 2*time.Second {
			t.Errorf("unexpected cfg: %+v", cfg)
		}
	})

	t.Run("custom valid flags strip trailing slash", func(t *testing.T) {
		cfg, err := parseFlags([]string{"-tasks", "250", "-url", "http://127.0.0.1:9090/", "-type", "email.send"}, io.Discard)
		if err != nil {
			t.Fatalf("parseFlags() error = %v", err)
		}
		if cfg.tasks != 250 {
			t.Errorf("tasks = %d, want 250", cfg.tasks)
		}
		if cfg.baseURL != "http://127.0.0.1:9090" {
			t.Errorf("baseURL = %q, want http://127.0.0.1:9090", cfg.baseURL)
		}
		if cfg.taskType != "email.send" {
			t.Errorf("taskType = %q, want email.send", cfg.taskType)
		}
	})

	for _, tc := range []struct {
		name string
		args []string
		env  map[string]string
	}{
		{name: "zero tasks without sustained", args: []string{"-tasks", "0"}},
		{name: "negative tasks", args: []string{"-tasks", "-3"}},
		{name: "negative tasks-per-sec", args: []string{"-tasks-per-sec", "-1"}},
		{name: "negative duration", args: []string{"-duration", "-1s"}},
		{name: "negative failure-rate", args: []string{"-failure-rate", "-0.1"}},
		{name: "failure-rate above 100", args: []string{"-failure-rate", "100.1"}},
		{name: "invalid PERF_FAILURE_RATE", env: map[string]string{"PERF_FAILURE_RATE": "abc"}},
		{name: "invalid PERF_DURATION", env: map[string]string{"PERF_DURATION": "ten"}},
		{name: "empty url", args: []string{"-url", ""}},
		{name: "empty type", args: []string{"-type", "   "}},
		{name: "missing scheme", args: []string{"-url", "localhost:8080"}},
		{name: "unsupported scheme", args: []string{"-url", "ftp://localhost:8080"}},
		{name: "query string in base url", args: []string{"-url", "http://localhost:8080?foo=bar"}},
		{name: "fragment in base url", args: []string{"-url", "http://localhost:8080#frag"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := loadConfig(tc.args, mapLookup(tc.env), io.Discard); err == nil {
				t.Fatalf("loadConfig(%v, %v) expected error, got nil", tc.args, tc.env)
			}
		})
	}
}

func TestReadDotEnvAndBuildEnvLookup(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")
	content := "# comment\nPERF_TASKS=123\nexport PERF_FAILURE_RATE=\"15\"\nPERF_TASK_TYPE='hash.sha256'\n"
	if err := os.WriteFile(envPath, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}

	t.Setenv("PERF_TASKS", "999")
	lookup := buildEnvLookup(envPath)

	if v, ok := lookup("PERF_TASKS"); !ok || v != "999" {
		t.Errorf("PERF_TASKS = (%q, %v), want (999, true) from process env override", v, ok)
	}
	if v, ok := lookup("PERF_FAILURE_RATE"); !ok || v != "15" {
		t.Errorf("PERF_FAILURE_RATE = (%q, %v), want (15, true)", v, ok)
	}
	if v, ok := lookup("PERF_TASK_TYPE"); !ok || v != "hash.sha256" {
		t.Errorf("PERF_TASK_TYPE = (%q, %v), want (hash.sha256, true)", v, ok)
	}
}

func TestRunBenchmark_BurstSustainedLatencyRetriesAndMetrics(t *testing.T) {
	const (
		burstTasks     = 10
		tasksPerSec    = 20
		sustainedDur   = 250 * time.Millisecond // 5 sustained tasks -> 15 total
		maxConcurrency = 4
	)

	type storedTask struct {
		polls       int
		attempts    int
		createdAt   time.Time
		completedAt *time.Time
		status      string
	}

	var (
		mu             sync.Mutex
		idempotencySet = make(map[string]struct{})
		tasks          = make(map[string]*storedTask)
		submitTimes    []time.Time
		nextID         atomic.Int64
		inFlight       atomic.Int32
		maxInFlight    atomic.Int32
		metricsCalls   atomic.Int32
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
		time.Sleep(2 * time.Millisecond)

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/metrics":
			call := metricsCalls.Add(1)
			cpu := 1.0
			mem := 40.0 * 1024 * 1024
			if call >= 2 {
				cpu = 2.0
				mem = 60.0 * 1024 * 1024
			}
			w.Header().Set("Content-Type", "text/plain")
			fmt.Fprintf(w, "process_cpu_seconds_total %.2f\nprocess_resident_memory_bytes %.0f\ngo_sched_gomaxprocs_threads 4\n", cpu, mem)

		case r.Method == http.MethodPost && r.URL.Path == "/tasks":
			done := trackInFlight()
			defer done()
			time.Sleep(2 * time.Millisecond)
			key := r.Header.Get("Idempotency-Key")
			if key == "" {
				http.Error(w, "missing Idempotency-Key", http.StatusBadRequest)
				return
			}

			var req struct {
				Type    string `json:"type"`
				Payload struct {
					FailureProbability *float64 `json:"failureProbability"`
					Permanent          *bool    `json:"permanent"`
				} `json:"payload"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			if req.Type != "hash.sha256" {
				http.Error(w, "unexpected task type", http.StatusBadRequest)
				return
			}
			if req.Payload.FailureProbability == nil || math.Abs(*req.Payload.FailureProbability-0.15) > 1e-9 {
				http.Error(w, fmt.Sprintf("unexpected failureProbability: %v", req.Payload.FailureProbability), http.StatusBadRequest)
				return
			}
			if req.Payload.Permanent != nil {
				http.Error(w, "unexpected permanent flag", http.StatusBadRequest)
				return
			}

			idNum := nextID.Add(1)
			id := fmt.Sprintf("task_%03d", idNum)
			now := time.Now().UTC()

			mu.Lock()
			if _, dup := idempotencySet[key]; dup {
				mu.Unlock()
				http.Error(w, "duplicate idempotency key", http.StatusConflict)
				return
			}
			idempotencySet[key] = struct{}{}

			attempts := 1
			if idNum%4 == 0 { // 3 retried tasks: task_004, task_008, task_012
				attempts = 3
			}
			tasks[id] = &storedTask{
				attempts:  attempts,
				createdAt: now.Add(-time.Duration(idNum*10) * time.Millisecond),
				status:    "pending",
			}
			submitTimes = append(submitTimes, time.Now())
			mu.Unlock()

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(submitResponse{
				ID:     id,
				Status: "pending",
			})

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/tasks/"):
			done := trackInFlight()
			defer done()
			time.Sleep(2 * time.Millisecond)
			id := strings.TrimPrefix(r.URL.Path, "/tasks/")

			mu.Lock()
			st, ok := tasks[id]
			if !ok {
				mu.Unlock()
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			st.polls++
			if st.polls == 1 {
				st.status = "pending"
			} else if st.polls == 2 {
				st.status = "processing"
			} else if st.completedAt == nil {
				doneAt := st.createdAt.Add(100 * time.Millisecond)
				if st.attempts > 1 {
					// Simulate extra retry backoff reflected in original submission -> completion latency.
					doneAt = st.createdAt.Add(400 * time.Millisecond)
				}
				st.completedAt = &doneAt
				if id == "task_010" {
					st.status = statusFailed
				} else {
					st.status = statusCompleted
				}
			}
			resp := taskStatusResponse{
				ID:          id,
				Status:      st.status,
				Attempts:    st.attempts,
				CreatedAt:   &st.createdAt,
				CompletedAt: st.completedAt,
			}
			mu.Unlock()

			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config{
		tasks:                 burstTasks,
		tasksPerSec:           tasksPerSec,
		duration:              sustainedDur,
		failureRate:           15,
		baseURL:               srv.URL,
		taskType:              "hash.sha256",
		concurrency:           maxConcurrency,
		pollInterval:          5 * time.Millisecond,
		metricsSampleInterval: 10 * time.Millisecond,
	}

	res, err := runBenchmark(context.Background(), newHTTPClient(cfg.concurrency), cfg)
	if err != nil {
		t.Fatalf("runBenchmark() error = %v", err)
	}

	wantTotal := burstTasks + 5
	if res.submitted != wantTotal {
		t.Errorf("submitted = %d, want %d", res.submitted, wantTotal)
	}
	if res.completed != wantTotal-1 {
		t.Errorf("completed = %d, want %d", res.completed, wantTotal-1)
	}
	if res.failed != 1 {
		t.Errorf("failed = %d, want 1", res.failed)
	}
	// Distinct tasks with attempts > 1: task_004, task_008, task_012 -> 3.
	if res.retried != 3 {
		t.Errorf("retried = %d, want 3", res.retried)
	}
	if res.burstSubmissionTime <= 0 {
		t.Errorf("burstSubmissionTime = %v, want > 0", res.burstSubmissionTime)
	}
	if res.sustainedSubmissionTime < 150*time.Millisecond {
		t.Errorf("sustainedSubmissionTime = %v, want paced over ~200ms+", res.sustainedSubmissionTime)
	}
	if res.totalTime < res.burstSubmissionTime+res.sustainedSubmissionTime {
		t.Errorf("totalTime (%v) < submission phases (%v)", res.totalTime, res.burstSubmissionTime+res.sustainedSubmissionTime)
	}
	if !res.hasLatency {
		t.Fatal("expected hasLatency = true")
	}
	// 11 tasks at 100ms + 3 retried tasks at 400ms -> p95 & p99 = 400ms, avg = (11*100 + 3*400)/14 = 164ms.
	if res.p95Latency != 400*time.Millisecond {
		t.Errorf("p95Latency = %v, want 400ms", res.p95Latency)
	}
	if res.p99Latency != 400*time.Millisecond {
		t.Errorf("p99Latency = %v, want 400ms", res.p99Latency)
	}
	if res.avgLatency < 160*time.Millisecond || res.avgLatency > 170*time.Millisecond {
		t.Errorf("avgLatency = %v, want ~164ms", res.avgLatency)
	}
	if !res.hasCPU || res.cpuUtilizationPct <= 0 {
		t.Errorf("expected positive CPU utilization, got hasCPU=%v pct=%v", res.hasCPU, res.cpuUtilizationPct)
	}
	if !res.hasMemory || res.peakMemoryBytes != 60*1024*1024 {
		t.Errorf("memory = (has=%v, avg=%v, peak=%v), want peak 60MiB", res.hasMemory, res.avgMemoryBytes, res.peakMemoryBytes)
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

func TestComputeLatencyStats(t *testing.T) {
	latencies := make([]time.Duration, 100)
	for i := range latencies {
		latencies[i] = time.Duration(100-i) * time.Millisecond // reverse order
	}

	avg, p95, p99 := computeLatencyStats(latencies)
	if avg != 50500*time.Microsecond {
		t.Errorf("avg = %v, want 50.5ms", avg)
	}
	if p95 != 95*time.Millisecond {
		t.Errorf("p95 = %v, want 95ms", p95)
	}
	if p99 != 99*time.Millisecond {
		t.Errorf("p99 = %v, want 99ms", p99)
	}
}

func TestPrintResults(t *testing.T) {
	t.Run("formats all measurements and throughput in order", func(t *testing.T) {
		var buf bytes.Buffer
		printResults(&buf, results{
			submitted:               1000,
			completed:               990,
			failed:                  10,
			retried:                 85,
			burstSubmissionTime:     420 * time.Millisecond,
			sustainedSubmissionTime: 10 * time.Second,
			totalTime:               20 * time.Second,
			hasLatency:              true,
			avgLatency:              150 * time.Millisecond,
			p95Latency:              420 * time.Millisecond,
			p99Latency:              890 * time.Millisecond,
			hasCPU:                  true,
			cpuUtilizationPct:       72.5,
			hasMemory:               true,
			avgMemoryBytes:          48 * 1024 * 1024,
			peakMemoryBytes:         64 * 1024 * 1024,
		})

		out := buf.String()
		expectedOrder := []string{
			"Performance Test Results",
			"Tasks submitted:           1000",
			"Tasks completed:           990",
			"Tasks failed:              10",
			"Retried tasks:             85",
			"Burst submission time:     0.42 seconds",
			"Sustained submission time: 10.00 seconds",
			"Total execution time:      20.00 seconds (from submission start until all tasks finish)",
			"Throughput:                50.00 tasks/sec",
			"Avg latency:               150.00 ms",
			"P95 latency:               420.00 ms",
			"P99 latency:               890.00 ms",
			"CPU utilization:           72.50%",
			"Memory utilization:        48.00 MiB (peak: 64.00 MiB)",
		}
		lastIdx := -1
		for _, want := range expectedOrder {
			idx := strings.Index(out, want)
			if idx == -1 {
				t.Errorf("output missing %q\nfull output:\n%s", want, out)
				continue
			}
			if idx <= lastIdx {
				t.Errorf("line %q appeared out of order\nfull output:\n%s", want, out)
			}
			lastIdx = idx
		}
	})

	t.Run("zero duration and missing optional metrics print fallbacks", func(t *testing.T) {
		var buf bytes.Buffer
		printResults(&buf, results{
			submitted: 1,
			completed: 1,
			totalTime: 0,
		})

		out := buf.String()
		for _, want := range []string{
			"Throughput:                0.00 tasks/sec",
			"Avg latency:               N/A",
			"P95 latency:               N/A",
			"P99 latency:               N/A",
			"CPU utilization:           N/A",
			"Memory utilization:        N/A",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("missing %q in:\n%s", want, out)
			}
		}
	})
}
