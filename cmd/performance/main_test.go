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
			"PERF_TASKS":            "100",
			"PERF_TASKS_PER_SEC":    "25",
			"PERF_DURATION":         "4s",
			"PERF_FAILURE_RATE":     "12.5",
			"PERF_URL":              "http://127.0.0.1:8081/",
			"PERF_TASK_TYPE":        "hash.sha256",
			"PERF_CONCURRENCY":      "16",
			"PERF_POLL_CONCURRENCY": "6",
			"PERF_POLL_INTERVAL":    "100ms",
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
		if cfg.pollConcurrency != 6 {
			t.Errorf("pollConcurrency = %d, want 6", cfg.pollConcurrency)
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
		{name: "negative concurrency", args: []string{"-concurrency", "0"}},
		{name: "negative poll-concurrency", args: []string{"-poll-concurrency", "-1"}},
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
	// Distinct tasks with attempts > 1: task_004, task_008, task_012 -> 3 tasks, 6 retry attempts, 21 total attempts.
	if res.retriedTasks != 3 {
		t.Errorf("retriedTasks = %d, want 3", res.retriedTasks)
	}
	if res.totalRetryAttempts != 6 {
		t.Errorf("totalRetryAttempts = %d, want 6", res.totalRetryAttempts)
	}
	if res.totalAttempts != 21 {
		t.Errorf("totalAttempts = %d, want 21", res.totalAttempts)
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
	if res.serverExecutionTime <= 0 {
		t.Errorf("serverExecutionTime = %v, want > 0", res.serverExecutionTime)
	}
	if !res.hasSubmitLatency || res.submitLatency.avg <= 0 {
		t.Errorf("expected positive submission latency, got has=%v stats=%+v", res.hasSubmitLatency, res.submitLatency)
	}
	if !res.hasLatency {
		t.Fatal("expected hasLatency = true")
	}
	// All 15 terminal tasks included (12 at 100ms including failed task_010 + 3 retried at 400ms):
	// avg = (12*100 + 3*400)/15 = 160ms, p95 & p99 = 400ms.
	if res.latency.p95 != 400*time.Millisecond {
		t.Errorf("latency.p95 = %v, want 400ms", res.latency.p95)
	}
	if res.latency.p99 != 400*time.Millisecond {
		t.Errorf("latency.p99 = %v, want 400ms", res.latency.p99)
	}
	if res.latency.avg != 160*time.Millisecond {
		t.Errorf("latency.avg = %v, want 160ms", res.latency.avg)
	}
	if !res.hasCompletedLatency || !res.hasFailedLatency || res.failedLatency.avg != 100*time.Millisecond {
		t.Errorf("expected completed and failed latency breakdowns, got completed=(%v,%+v) failed=(%v,%+v)",
			res.hasCompletedLatency, res.completedLatency, res.hasFailedLatency, res.failedLatency)
	}
	if !res.hasBurstLatency || !res.hasSustainedLatency {
		t.Errorf("expected burst and sustained latency breakdowns, got burst=%v sustained=%v", res.hasBurstLatency, res.hasSustainedLatency)
	}
	if !res.hasCPUCores || res.avgCPUCores <= 0 || !res.hasCPU || res.cpuUtilizationPct <= 0 || res.cpuGomaxprocs != 4 {
		t.Errorf("expected positive CPU stats with gomaxprocs=4, got hasCores=%v avgCores=%v hasCPU=%v pct=%v gomaxprocs=%d",
			res.hasCPUCores, res.avgCPUCores, res.hasCPU, res.cpuUtilizationPct, res.cpuGomaxprocs)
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

	stats := computeLatencyStats(latencies)
	if stats.avg != 50500*time.Microsecond {
		t.Errorf("avg = %v, want 50.5ms", stats.avg)
	}
	if stats.p50 != 50*time.Millisecond {
		t.Errorf("p50 = %v, want 50ms", stats.p50)
	}
	if stats.p95 != 95*time.Millisecond {
		t.Errorf("p95 = %v, want 95ms", stats.p95)
	}
	if stats.p99 != 99*time.Millisecond {
		t.Errorf("p99 = %v, want 99ms", stats.p99)
	}
	if stats.max != 100*time.Millisecond {
		t.Errorf("max = %v, want 100ms", stats.max)
	}
}

func TestPrintResults(t *testing.T) {
	t.Run("formats all measurements and goodput in order", func(t *testing.T) {
		var buf bytes.Buffer
		printResults(&buf, results{
			submitted:               1000,
			completed:               990,
			failed:                  10,
			retriedTasks:            85,
			totalRetryAttempts:      120,
			totalAttempts:           1120,
			burstSubmissionTime:     420 * time.Millisecond,
			sustainedSubmissionTime: 10 * time.Second,
			sustainedTargetRate:     100,
			sustainedAchievedRate:   99.5,
			hasScheduleLag:          true,
			avgScheduleLag:          1 * time.Millisecond,
			p95ScheduleLag:          4 * time.Millisecond,
			maxScheduleLag:          9 * time.Millisecond,
			serverExecutionTime:     20 * time.Second,
			totalTime:               20500 * time.Millisecond,
			hasSubmitLatency:        true,
			submitLatency: latencyStats{
				avg: 2 * time.Millisecond,
				p50: 1500 * time.Microsecond,
				p95: 5 * time.Millisecond,
				p99: 8 * time.Millisecond,
			},
			hasLatency: true,
			latency: latencyStats{
				avg: 150 * time.Millisecond,
				p50: 120 * time.Millisecond,
				p95: 420 * time.Millisecond,
				p99: 890 * time.Millisecond,
				max: 1200 * time.Millisecond,
			},
			hasExecLatency:        true,
			execAvgLatency:        80 * time.Millisecond,
			execP95Latency:        150 * time.Millisecond,
			execP99Latency:        220 * time.Millisecond,
			hasServerMetrics:      true,
			serverSubmittedDelta:  1000,
			serverCompletedDelta:  990,
			serverFailedDelta:     10,
			serverRetriedDelta:    120,
			hasCPUCores:           true,
			avgCPUCores:           2.9,
			peakCPUCores:          3.6,
			hasCPU:                true,
			cpuUtilizationPct:     72.5,
			peakCPUUtilizationPct: 90.0,
			cpuGomaxprocs:         4,
			hasMemory:             true,
			avgMemoryBytes:        48 * 1024 * 1024,
			peakMemoryBytes:       64 * 1024 * 1024,
			memMetricLabel:        "RSS",
		})

		out := buf.String()
		expectedOrder := []string{
			"Performance Test Results",
			"Tasks submitted:           1000",
			"Tasks completed:           990",
			"Tasks failed:              10",
			"Retried tasks:             85 (retries: 120)",
			"Burst submission time:     0.42 seconds",
			"Sustained submission time: 10.00 seconds",
			"Total execution time:      20.00 seconds",
			"Throughput:                49.50 tasks/sec",
			"Avg latency:               150.00 ms",
			"P50 latency:               120.00 ms",
			"P95 latency:               420.00 ms",
			"P99 latency:               890.00 ms",
			"CPU utilization:           72.50% (peak: 90.00%)",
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

func TestRunBenchmark_MetricsGuidedDrainAvoidsThunderingHerd(t *testing.T) {
	const taskCount = 12
	var (
		mu             sync.Mutex
		nextID         atomic.Int64
		getCalls       atomic.Int32
		metricsPollNum atomic.Int32
		inFlightPoll   atomic.Int32
		maxInFlightGet atomic.Int32
		tasks          = make(map[string]taskStatusResponse)
	)

	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/tasks":
			idNum := nextID.Add(1)
			id := fmt.Sprintf("t_%d", idNum)
			created := baseTime
			doneAt := baseTime.Add(100 * time.Millisecond)
			if idNum == taskCount {
				doneAt = baseTime.Add(500 * time.Millisecond)
			}
			status := statusCompleted
			attempts := 1
			if idNum == 1 {
				status = statusFailed
				attempts = 3
				doneAt = baseTime.Add(300 * time.Millisecond)
			}
			mu.Lock()
			tasks[id] = taskStatusResponse{
				ID:          id,
				Status:      status,
				Attempts:    attempts,
				CreatedAt:   &created,
				CompletedAt: &doneAt,
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(submitResponse{ID: id, Status: "pending"})

		case r.Method == http.MethodGet && r.URL.Path == "/metrics":
			call := metricsPollNum.Add(1)
			completed := 100
			failed := 5
			retried := 10
			recoveries := 1
			cpu := 10.0
			mem := 50.0 * 1024 * 1024
			b01 := 100.0
			b05 := 105.0
			bInf := 105.0
			execSum := 8.0
			execCnt := 105.0

			mu.Lock()
			submittedCount := len(tasks)
			mu.Unlock()

			if call >= 3 {
				completed = 111
				failed = 6
				retried = 12
				recoveries = 2
				cpu = 11.0
				mem = 60.0 * 1024 * 1024
				b01 = 109.0
				b05 = 117.0
				bInf = 117.0
				execSum = 9.2
				execCnt = 117.0
			} else if call == 2 {
				completed = 104
				cpu = 10.5
			}

			w.Header().Set("Content-Type", "text/plain")
			fmt.Fprintf(w, "process_cpu_seconds_total %.2f\n", cpu)
			fmt.Fprintf(w, "process_resident_memory_bytes %.0f\n", mem)
			fmt.Fprintf(w, "go_sched_gomaxprocs_threads 4\n")
			fmt.Fprintf(w, "worker_lease_recoveries_total %d\n", recoveries)
			fmt.Fprintf(w, "tasks_submitted_total{task_type=\"hash.sha256\"} %d\n", 105+submittedCount)
			fmt.Fprintf(w, "tasks_completed_total{task_type=\"hash.sha256\"} %d\n", completed)
			fmt.Fprintf(w, "tasks_failed_total{task_type=\"hash.sha256\"} %d\n", failed)
			fmt.Fprintf(w, "tasks_retried_total{task_type=\"hash.sha256\"} %d\n", retried)
			fmt.Fprintf(w, "task_execution_duration_seconds_bucket{task_type=\"hash.sha256\",le=\"0.1\"} %.0f\n", b01)
			fmt.Fprintf(w, "task_execution_duration_seconds_bucket{task_type=\"hash.sha256\",le=\"0.5\"} %.0f\n", b05)
			fmt.Fprintf(w, "task_execution_duration_seconds_bucket{task_type=\"hash.sha256\",le=\"+Inf\"} %.0f\n", bInf)
			fmt.Fprintf(w, "task_execution_duration_seconds_sum{task_type=\"hash.sha256\"} %.2f\n", execSum)
			fmt.Fprintf(w, "task_execution_duration_seconds_count{task_type=\"hash.sha256\"} %.0f\n", execCnt)

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/tasks/"):
			cur := inFlightPoll.Add(1)
			for {
				prev := maxInFlightGet.Load()
				if cur <= prev || maxInFlightGet.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			inFlightPoll.Add(-1)

			getCalls.Add(1)
			id := strings.TrimPrefix(r.URL.Path, "/tasks/")
			mu.Lock()
			resp := tasks[id]
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config{
		tasks:                 taskCount,
		baseURL:               srv.URL,
		taskType:              "hash.sha256",
		concurrency:           12,
		pollConcurrency:       3,
		pollInterval:          5 * time.Millisecond,
		metricsSampleInterval: 50 * time.Millisecond,
	}

	res, err := runBenchmark(context.Background(), newHTTPClient(cfg.concurrency), cfg)
	if err != nil {
		t.Fatalf("runBenchmark() error = %v", err)
	}

	if got := getCalls.Load(); got != taskCount {
		t.Errorf("GET /tasks/{id} calls = %d, want exactly %d (single post-drain fetch)", got, taskCount)
	}
	if got := maxInFlightGet.Load(); got > 3 {
		t.Errorf("maxInFlightGet = %d, exceeded pollConcurrency=3", got)
	}
	if res.serverExecutionTime != 500*time.Millisecond {
		t.Errorf("serverExecutionTime = %v, want 500ms", res.serverExecutionTime)
	}
	if !res.hasServerMetrics || res.serverCompletedDelta != 11 || res.serverFailedDelta != 1 || res.serverRetriedDelta != 2 || res.serverLeaseRecoveriesDelta != 1 {
		t.Errorf("unexpected server metrics delta: %+v", res)
	}
	if !res.hasExecLatency || res.execAvgLatency != 100*time.Millisecond {
		t.Errorf("expected execAvgLatency=100ms, got has=%v avg=%v", res.hasExecLatency, res.execAvgLatency)
	}
}

func TestRunBenchmark_ObservedLatencyFallbackDoesNotMixWithServerLatency(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/tasks" {
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(submitResponse{ID: "t1", Status: "pending"})
			return
		}
		_ = json.NewEncoder(w).Encode(taskStatusResponse{ID: "t1", Status: statusCompleted, Attempts: 1})
	}))
	defer srv.Close()

	cfg := config{
		tasks:        1,
		baseURL:      srv.URL,
		concurrency:  1,
		pollInterval: 5 * time.Millisecond,
	}

	res, err := runBenchmark(context.Background(), newHTTPClient(1), cfg)
	if err != nil {
		t.Fatalf("runBenchmark() error = %v", err)
	}
	if res.hasLatency {
		t.Error("expected hasLatency = false when DB timestamps are absent")
	}
	if !res.hasObservedLatency {
		t.Error("expected hasObservedLatency = true when falling back to client observation")
	}
}

func TestComputeCPUStats_NoClientFallbackAndIdleTrim(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	snaps := []metricsSnapshot{
		{wallTime: t0, hasCPU: true, cpuSeconds: 1.0},
		{wallTime: t0.Add(1 * time.Second), hasCPU: true, cpuSeconds: 2.5},
		{wallTime: t0.Add(2 * time.Second), hasCPU: true, cpuSeconds: 2.5},
	}

	stats := computeCPUStats(snaps)
	if !stats.hasCPUCores {
		t.Fatal("expected hasCPUCores = true")
	}
	if stats.hasPct {
		t.Fatal("expected hasPct = false when server GOMAXPROCS is absent (must not fall back to client runtime.NumCPU)")
	}
	if math.Abs(stats.avgCPUCores-1.5) > 1e-9 {
		t.Errorf("avgCPUCores = %v, want 1.5 (trailing idle sample should be trimmed)", stats.avgCPUCores)
	}
}

func TestComputeMemoryStats_TimeWeighted(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	snaps := []metricsSnapshot{
		{wallTime: t0, hasMemory: true, memBytes: 100, memMetricLabel: "RSS"},
		{wallTime: t0.Add(10 * time.Second), hasMemory: true, memBytes: 100, memMetricLabel: "RSS"},
		{wallTime: t0.Add(10*time.Second + 100*time.Millisecond), hasMemory: true, memBytes: 200, memMetricLabel: "RSS"},
	}

	avg, peak, label, ok := computeMemoryStats(snaps)
	if !ok || label != "RSS" || peak != 200 {
		t.Fatalf("unexpected memory stats: avg=%v peak=%v label=%q ok=%v", avg, peak, label, ok)
	}
	if avg > 101.0 || avg < 100.0 {
		t.Errorf("expected time-weighted avg near 100.5, got %v", avg)
	}
}

func TestParsePrometheusLineAndHistogramQuantile(t *testing.T) {
	line := `custom_metric{label="hello world",task_type="hash.sha256"} 42.5`
	name, labels, val, ok := parsePrometheusLine(line)
	if !ok || name != "custom_metric" || labels["label"] != "hello world" || labels["task_type"] != "hash.sha256" || val != 42.5 {
		t.Fatalf("unexpected parsePrometheusLine result: ok=%v name=%q labels=%v val=%v", ok, name, labels, val)
	}

	startB := map[float64]float64{0.05: 0, 0.10: 0, math.Inf(1): 0}
	endB := map[float64]float64{0.05: 0, 0.10: 100, math.Inf(1): 100}
	q95, ok := histogramQuantile(startB, endB, 0.95)
	if !ok || math.Abs(q95-0.0975) > 1e-9 {
		t.Errorf("histogramQuantile(0.95) = (%v, %v), want 0.0975", q95, ok)
	}
}

func TestSubmitSustainedTasks_TracksScheduleLagUnderBackpressure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(40 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(submitResponse{ID: "t", Status: "pending"})
	}))
	defer srv.Close()

	cfg := config{
		tasks:        0,
		tasksPerSec:  100,
		duration:     50 * time.Millisecond,
		baseURL:      srv.URL,
		concurrency:  1,
		pollInterval: 5 * time.Millisecond,
	}

	tasks, err := submitSustainedTasks(context.Background(), newHTTPClient(1), srv.URL+"/tasks", "run1", 0, cfg.tasksPerSec, cfg.duration, cfg.concurrency, []byte(`{}`))
	if err != nil {
		t.Fatalf("submitSustainedTasks() error = %v", err)
	}
	if len(tasks) != 5 {
		t.Fatalf("len(tasks) = %d, want 5", len(tasks))
	}
	lastLag := tasks[4].submittedAt.Sub(tasks[4].scheduledAt)
	if lastLag < 60*time.Millisecond {
		t.Errorf("expected schedule lag >= 60ms under backpressure, got %v", lastLag)
	}
}

func TestParseAndComputeDBStatsAndOpLatencies(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	startBody := strings.Join([]string{
		`go_sql_max_open_connections{db_name="gotask"} 25`,
		`go_sql_open_connections{db_name="gotask"} 5`,
		`go_sql_in_use_connections{db_name="gotask"} 0`,
		`go_sql_idle_connections{db_name="gotask"} 5`,
		`go_sql_wait_count_total{db_name="gotask"} 2`,
		`go_sql_wait_duration_seconds_total{db_name="gotask"} 0.01`,
		`go_sql_max_idle_closed_total{db_name="gotask"} 1`,
		`go_sql_max_idle_time_closed_total{db_name="gotask"} 0`,
		`go_sql_max_lifetime_closed_total{db_name="gotask"} 0`,
		`pg_stat_activity_sessions{state="idle",wait_event="ClientRead",wait_event_type="Client"} 5`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="conn_acquire",le="0.0001"} 10`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="conn_acquire",le="+Inf"} 10`,
		`db_operation_duration_seconds_sum{operation="create_or_get",phase="conn_acquire"} 0.0002`,
		`db_operation_duration_seconds_count{operation="create_or_get",phase="conn_acquire"} 10`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="query_exec",le="0.001"} 10`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="query_exec",le="+Inf"} 10`,
		`db_operation_duration_seconds_sum{operation="create_or_get",phase="query_exec"} 0.0048`,
		`db_operation_duration_seconds_count{operation="create_or_get",phase="query_exec"} 10`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="total",le="0.001"} 10`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="total",le="0.005"} 10`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="total",le="+Inf"} 10`,
		`db_operation_duration_seconds_sum{operation="create_or_get",phase="total"} 0.005`,
		`db_operation_duration_seconds_count{operation="create_or_get",phase="total"} 10`,
	}, "\n")

	midBody := strings.Join([]string{
		`go_sql_max_open_connections{db_name="gotask"} 25`,
		`go_sql_open_connections{db_name="gotask"} 25`,
		`go_sql_in_use_connections{db_name="gotask"} 25`,
		`go_sql_idle_connections{db_name="gotask"} 0`,
		`go_sql_wait_count_total{db_name="gotask"} 12`,
		`go_sql_wait_duration_seconds_total{db_name="gotask"} 0.21`,
		`go_sql_max_idle_closed_total{db_name="gotask"} 1`,
		`go_sql_max_idle_time_closed_total{db_name="gotask"} 0`,
		`go_sql_max_lifetime_closed_total{db_name="gotask"} 0`,
		`pg_stat_activity_sessions{state="active",wait_event="",wait_event_type=""} 18`,
		`pg_stat_activity_sessions{state="active",wait_event="tuple",wait_event_type="Lock"} 3`,
		`pg_stat_activity_sessions{state="active",wait_event="WALSync",wait_event_type="IO"} 4`,
	}, "\n")

	endBody := strings.Join([]string{
		`go_sql_max_open_connections{db_name="gotask"} 25`,
		`go_sql_open_connections{db_name="gotask"} 15`,
		`go_sql_in_use_connections{db_name="gotask"} 10`,
		`go_sql_idle_connections{db_name="gotask"} 5`,
		`go_sql_wait_count_total{db_name="gotask"} 14`,
		`go_sql_wait_duration_seconds_total{db_name="gotask"} 0.25`,
		`go_sql_max_idle_closed_total{db_name="gotask"} 4`,
		`go_sql_max_idle_time_closed_total{db_name="gotask"} 0`,
		`go_sql_max_lifetime_closed_total{db_name="gotask"} 1`,
		`pg_stat_activity_sessions{state="active",wait_event="",wait_event_type=""} 9`,
		`pg_stat_activity_sessions{state="active",wait_event="WALSync",wait_event_type="IO"} 1`,
		`pg_stat_activity_sessions{state="idle",wait_event="ClientRead",wait_event_type="Client"} 5`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="conn_acquire",le="0.0001"} 60`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="conn_acquire",le="0.001"} 110`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="conn_acquire",le="+Inf"} 110`,
		`db_operation_duration_seconds_sum{operation="create_or_get",phase="conn_acquire"} 0.0102`,
		`db_operation_duration_seconds_count{operation="create_or_get",phase="conn_acquire"} 110`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="query_exec",le="0.001"} 60`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="query_exec",le="0.005"} 110`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="query_exec",le="+Inf"} 110`,
		`db_operation_duration_seconds_sum{operation="create_or_get",phase="query_exec"} 0.1948`,
		`db_operation_duration_seconds_count{operation="create_or_get",phase="query_exec"} 110`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="total",le="0.001"} 60`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="total",le="0.005"} 110`,
		`db_operation_duration_seconds_bucket{operation="create_or_get",phase="total",le="+Inf"} 110`,
		`db_operation_duration_seconds_sum{operation="create_or_get",phase="total"} 0.205`,
		`db_operation_duration_seconds_count{operation="create_or_get",phase="total"} 110`,
		`db_operation_duration_seconds_bucket{operation="claim_next",phase="conn_acquire",le="0.0001"} 200`,
		`db_operation_duration_seconds_bucket{operation="claim_next",phase="conn_acquire",le="+Inf"} 200`,
		`db_operation_duration_seconds_sum{operation="claim_next",phase="conn_acquire"} 0.020`,
		`db_operation_duration_seconds_count{operation="claim_next",phase="conn_acquire"} 200`,
		`db_operation_duration_seconds_bucket{operation="claim_next",phase="query_exec",le="0.001"} 100`,
		`db_operation_duration_seconds_bucket{operation="claim_next",phase="query_exec",le="0.005"} 200`,
		`db_operation_duration_seconds_bucket{operation="claim_next",phase="query_exec",le="+Inf"} 200`,
		`db_operation_duration_seconds_sum{operation="claim_next",phase="query_exec"} 0.380`,
		`db_operation_duration_seconds_count{operation="claim_next",phase="query_exec"} 200`,
		`db_operation_duration_seconds_bucket{operation="claim_next",phase="total",le="0.001"} 100`,
		`db_operation_duration_seconds_bucket{operation="claim_next",phase="total",le="0.005"} 200`,
		`db_operation_duration_seconds_bucket{operation="claim_next",phase="total",le="+Inf"} 200`,
		`db_operation_duration_seconds_sum{operation="claim_next",phase="total"} 0.400`,
		`db_operation_duration_seconds_count{operation="claim_next",phase="total"} 200`,
		`db_operation_duration_seconds_bucket{operation="complete",phase="conn_acquire",le="0.0001"} 100`,
		`db_operation_duration_seconds_bucket{operation="complete",phase="conn_acquire",le="+Inf"} 100`,
		`db_operation_duration_seconds_sum{operation="complete",phase="conn_acquire"} 0.010`,
		`db_operation_duration_seconds_count{operation="complete",phase="conn_acquire"} 100`,
		`db_operation_duration_seconds_bucket{operation="complete",phase="query_exec",le="0.001"} 100`,
		`db_operation_duration_seconds_bucket{operation="complete",phase="query_exec",le="+Inf"} 100`,
		`db_operation_duration_seconds_sum{operation="complete",phase="query_exec"} 0.040`,
		`db_operation_duration_seconds_count{operation="complete",phase="query_exec"} 100`,
		`db_operation_duration_seconds_bucket{operation="complete",phase="total",le="0.001"} 100`,
		`db_operation_duration_seconds_bucket{operation="complete",phase="total",le="+Inf"} 100`,
		`db_operation_duration_seconds_sum{operation="complete",phase="total"} 0.050`,
		`db_operation_duration_seconds_count{operation="complete",phase="total"} 100`,
	}, "\n")

	startSnap := parsePrometheusMetrics(startBody, t0, "hash.sha256")
	midSnap := parsePrometheusMetrics(midBody, t0.Add(1*time.Second), "hash.sha256")
	endSnap := parsePrometheusMetrics(endBody, t0.Add(2*time.Second), "hash.sha256")

	pool, ok := computeDBPoolStats([]metricsSnapshot{startSnap, midSnap, endSnap})
	if !ok {
		t.Fatal("expected computeDBPoolStats ok = true")
	}
	if pool.maxOpenConns != 25 || pool.peakOpenConns != 25 || pool.peakInUseConns != 25 || pool.minIdleConns != 0 || pool.peakIdleConns != 5 {
		t.Fatalf("unexpected pool bounds: %+v", pool)
	}
	if pool.waitCountDelta != 12 || pool.waitDurationDelta != 240*time.Millisecond {
		t.Fatalf("wait delta = (%d, %v), want (12, 240ms)", pool.waitCountDelta, pool.waitDurationDelta)
	}
	if pool.maxIdleClosed != 3 || pool.maxLifetimeClosed != 1 {
		t.Fatalf("closed deltas = (%d, %d), want (3, 1)", pool.maxIdleClosed, pool.maxLifetimeClosed)
	}
	if len(pool.samples) != 3 || pool.samples[1].waitCountDelta != 10 || pool.samples[1].waitDurationDelta != 200*time.Millisecond {
		t.Fatalf("unexpected samples: %+v", pool.samples)
	}

	ops, ok := computeDBOpStats(startSnap, true, endSnap, true)
	if !ok || len(ops) != 4 {
		t.Fatalf("computeDBOpStats() = (%d, %v), want (4, true)", len(ops), ok)
	}
	if ops[0].operation != "create_or_get" ||
		ops[0].phases[0].phase != "conn_acquire" || ops[0].phases[0].count != 100 || ops[0].phases[0].avg != 100*time.Microsecond ||
		ops[0].phases[1].phase != "query_exec" || ops[0].phases[1].count != 100 || ops[0].phases[1].avg != 1900*time.Microsecond ||
		ops[0].phases[2].phase != "total" || ops[0].phases[2].count != 100 || ops[0].phases[2].avg != 2*time.Millisecond {
		t.Errorf("create_or_get = %+v", ops[0])
	}
	if ops[1].operation != "claim_next" || ops[1].phases[2].count != 200 || ops[1].phases[2].avg != 2*time.Millisecond {
		t.Errorf("claim_next = %+v, want total count=200 avg=2ms", ops[1])
	}
	if ops[2].operation != "complete" || ops[2].phases[0].avg != 100*time.Microsecond || ops[2].phases[1].avg != 400*time.Microsecond || ops[2].phases[2].avg != 500*time.Microsecond {
		t.Errorf("complete = %+v", ops[2])
	}
	if ops[3].operation != "renew_lease" || ops[3].phases[2].count != 0 {
		t.Errorf("renew_lease = %+v, want count=0", ops[3])
	}

	pgAct, ok := computePGActivityStats([]metricsSnapshot{startSnap, midSnap, endSnap})
	if !ok {
		t.Fatal("expected computePGActivityStats ok = true")
	}
	if pgAct.peakTotal != 25 || pgAct.peakRunning != 18 || pgAct.peakLockWait != 3 || pgAct.peakOtherWait != 4 || pgAct.peakIdle != 5 {
		t.Fatalf("unexpected pgActivity peaks: %+v", pgAct)
	}
	if len(pgAct.waitEvents) != 2 || pgAct.waitEvents[0].name != "IO:WALSync" || pgAct.waitEvents[1].name != "Lock:tuple" {
		t.Fatalf("unexpected pgActivity waitEvents: %+v", pgAct.waitEvents)
	}
	if len(pgAct.samples) != 3 || pgAct.samples[1].waitEvents != "IO:WALSync=4, Lock:tuple=3" {
		t.Fatalf("unexpected pgActivity samples: %+v", pgAct.samples)
	}

	var buf bytes.Buffer
	printResults(&buf, results{
		submitted:     100,
		completed:     100,
		totalTime:     2 * time.Second,
		hasDBStats:    true,
		dbPool:        pool,
		hasDBOpStats:  true,
		dbOps:         ops,
		hasPGActivity: true,
		pgActivity:    pgAct,
	})
	out := buf.String()
	for _, want := range []string{
		"Database Pool Stats",
		"Max open connections:      25",
		"Connection waits:          12 (total: 240.00 ms, avg/wait: 20.00 ms)",
		"Database Pool Samples (1s)",
		"Database Operation Latencies",
		"CreateOrGet:",
		"conn_acquire:",
		"query_exec:",
		"total:",
		"ClaimNext:",
		"Task completion:",
		"Heartbeat renewal:",
		"PostgreSQL pg_stat_activity Summary (1s samples)",
		"Active (executing SQL):",
		"Active (waiting on locks):",
		"Active wait events:        IO:WALSync (avg 1.67, peak 4), Lock:tuple (avg 1.00, peak 3)",
		"PostgreSQL pg_stat_activity Samples (1s)",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("printResults output missing %q\nfull output:\n%s", want, out)
		}
	}
}

func TestRedisPoolStatsAndBackendReporting(t *testing.T) {
	body := `
redis_pool_hits_total 120
redis_pool_misses_total 4
redis_pool_timeouts_total 0
redis_pool_total_connections 6
redis_pool_idle_connections 4
redis_pool_stale_connections_total 1
`
	t0 := time.Now()
	s0 := parsePrometheusMetrics(body, t0, "hash.sha256")
	s1 := parsePrometheusMetrics(`
redis_pool_hits_total 220
redis_pool_misses_total 6
redis_pool_timeouts_total 1
redis_pool_total_connections 10
redis_pool_idle_connections 2
redis_pool_stale_connections_total 2
`, t0.Add(2*time.Second), "hash.sha256")

	rp, ok := computeRedisPoolStats([]metricsSnapshot{s0, s1})
	if !ok {
		t.Fatal("computeRedisPoolStats() ok = false, want true")
	}
	if rp.hitsDelta != 100 || rp.missesDelta != 2 || rp.timeoutsDelta != 1 || rp.staleConnsDelta != 1 {
		t.Errorf("unexpected deltas: %+v", rp)
	}
	if rp.peakTotalConns != 10 || rp.minIdleConns != 2 || rp.peakIdleConns != 4 {
		t.Errorf("unexpected connection bounds: %+v", rp)
	}

	var buf bytes.Buffer
	printResults(&buf, results{
		storageBackend:    "redis",
		submitted:         10,
		completed:         10,
		totalTime:         time.Second,
		hasRedisPoolStats: true,
		redisPool:         rp,
		hasDBOpStats:      true,
		dbOps: []dbOpLatencyStats{
			{
				operation: "create_or_get",
				label:     "CreateOrGet",
				phases: []dbOpPhaseStats{
					{phase: "query_exec", count: 10, totalTime: 20 * time.Millisecond, avg: 2 * time.Millisecond},
					{phase: "total", count: 10, totalTime: 25 * time.Millisecond, avg: 2500 * time.Microsecond},
				},
			},
		},
	})
	out := buf.String()
	for _, want := range []string{
		"Storage backend:           redis",
		"Redis Pool Stats",
		"Pool hits / misses:        100 hits, 2 misses",
		"Redis Operation Latencies",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q\n%s", want, out)
		}
	}
}
