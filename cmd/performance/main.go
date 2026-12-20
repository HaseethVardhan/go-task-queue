package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	defaultTaskCount             = 5000
	defaultTasksPerSec           = 0
	defaultSustainedDuration     = 0 * time.Second
	defaultFailureRate           = 0.0
	defaultGoTaskURL             = "http://localhost:8080"
	defaultTaskType              = "hash.sha256"
	defaultMaxConcurrency        = 50
	defaultPollInterval          = 500 * time.Millisecond
	defaultMetricsSampleInterval = 1 * time.Second
	defaultRequestTimeout        = 10 * time.Second
	maxResponseBodyBytes         = 1 << 20
	maxErrorBodyBytes            = 4 << 10
)

const (
	statusCompleted = "completed"
	statusFailed    = "failed"
)

type config struct {
	tasks                 int
	tasksPerSec           int
	duration              time.Duration
	failureRate           float64 // Percentage in [0, 100], mapped to failureProbability = failureRate / 100.
	baseURL               string
	taskType              string
	concurrency           int
	pollInterval          time.Duration
	metricsSampleInterval time.Duration
}

type results struct {
	submitted               int
	completed               int
	failed                  int
	retried                 int
	burstSubmissionTime     time.Duration
	sustainedSubmissionTime time.Duration
	totalTime               time.Duration
	hasLatency              bool
	avgLatency              time.Duration
	p95Latency              time.Duration
	p99Latency              time.Duration
	hasCPU                  bool
	cpuUtilizationPct       float64
	hasMemory               bool
	avgMemoryBytes          float64
	peakMemoryBytes         float64
}

type submitResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

type taskStatusResponse struct {
	ID          string     `json:"id"`
	Status      string     `json:"status"`
	Attempts    int        `json:"attempts"`
	CreatedAt   *time.Time `json:"created_at"`
	CompletedAt *time.Time `json:"completed_at"`
}

type submittedTask struct {
	id          string
	submittedAt time.Time
}

type metricsSnapshot struct {
	wallTime   time.Time
	hasCPU     bool
	cpuSeconds float64
	hasMemory  bool
	memBytes   float64
	gomaxprocs float64
}

func main() {
	lookup := buildEnvLookup(".env")
	cfg, err := loadConfig(os.Args[1:], lookup, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintf(os.Stderr, "invalid arguments: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client := newHTTPClient(cfg.concurrency)

	res, err := runBenchmark(ctx, client, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
		os.Exit(1)
	}

	printResults(os.Stdout, res)
}

func buildEnvLookup(dotEnvPath string) func(string) (string, bool) {
	fileVars := readDotEnv(dotEnvPath)
	return func(key string) (string, bool) {
		if val, ok := os.LookupEnv(key); ok {
			return val, true
		}
		val, ok := fileVars[key]
		return val, ok
	}
}

func readDotEnv(path string) map[string]string {
	vars := make(map[string]string)
	f, err := os.Open(path)
	if err != nil {
		return vars
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		idx := strings.IndexByte(line, '=')
		if idx <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		val := strings.TrimSpace(line[idx+1:])
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		}
		if key != "" {
			vars[key] = val
		}
	}
	return vars
}

func parseFlags(args []string, errOut io.Writer) (config, error) {
	return loadConfig(args, nil, errOut)
}

func loadConfig(args []string, lookup func(string) (string, bool), errOut io.Writer) (config, error) {
	cfg := config{
		tasks:                 defaultTaskCount,
		tasksPerSec:           defaultTasksPerSec,
		duration:              defaultSustainedDuration,
		failureRate:           defaultFailureRate,
		baseURL:               defaultGoTaskURL,
		taskType:              defaultTaskType,
		concurrency:           defaultMaxConcurrency,
		pollInterval:          defaultPollInterval,
		metricsSampleInterval: defaultMetricsSampleInterval,
	}

	if lookup != nil {
		if err := applyEnvDefaults(lookup, &cfg); err != nil {
			return config{}, err
		}
	}

	fs := flag.NewFlagSet("performance", flag.ContinueOnError)
	fs.SetOutput(errOut)

	tasks := fs.Int("tasks", cfg.tasks, "number of initial burst tasks to submit (env: PERF_TASKS)")
	tasksPerSec := fs.Int("tasks-per-sec", cfg.tasksPerSec, "sustained tasks/sec to submit after initial burst (env: PERF_TASKS_PER_SEC)")
	duration := fs.Duration("duration", cfg.duration, "sustained submission duration after initial burst (env: PERF_DURATION)")
	failureRate := fs.Float64("failure-rate", cfg.failureRate, "approximate percentage [0-100] of task attempts that fail (env: PERF_FAILURE_RATE)")
	rawURL := fs.String("url", cfg.baseURL, "GoTask base URL (env: PERF_URL)")
	taskType := fs.String("type", cfg.taskType, "task type to submit (env: PERF_TASK_TYPE)")
	concurrency := fs.Int("concurrency", cfg.concurrency, "max concurrent HTTP requests (env: PERF_CONCURRENCY)")
	pollInterval := fs.Duration("poll-interval", cfg.pollInterval, "poll interval while waiting for task completion (env: PERF_POLL_INTERVAL)")

	if err := fs.Parse(args); err != nil {
		return config{}, err
	}

	cfg.tasks = *tasks
	cfg.tasksPerSec = *tasksPerSec
	cfg.duration = *duration
	cfg.failureRate = *failureRate
	cfg.taskType = strings.TrimSpace(*taskType)
	cfg.concurrency = *concurrency
	cfg.pollInterval = *pollInterval

	baseURL, err := normalizeBaseURL(*rawURL)
	if err != nil {
		return config{}, err
	}
	cfg.baseURL = baseURL

	if err := cfg.validate(); err != nil {
		return config{}, err
	}

	return cfg, nil
}

func applyEnvDefaults(lookup func(string) (string, bool), cfg *config) error {
	if val, ok := lookupNonEmpty(lookup, "PERF_TASKS"); ok {
		v, err := strconv.Atoi(val)
		if err != nil {
			return fmt.Errorf("invalid PERF_TASKS %q: %w", val, err)
		}
		cfg.tasks = v
	}
	if val, ok := lookupNonEmpty(lookup, "PERF_TASKS_PER_SEC"); ok {
		v, err := strconv.Atoi(val)
		if err != nil {
			return fmt.Errorf("invalid PERF_TASKS_PER_SEC %q: %w", val, err)
		}
		cfg.tasksPerSec = v
	}
	if val, ok := lookupNonEmpty(lookup, "PERF_DURATION"); ok {
		v, err := time.ParseDuration(val)
		if err != nil {
			return fmt.Errorf("invalid PERF_DURATION %q: %w", val, err)
		}
		cfg.duration = v
	}
	if val, ok := lookupNonEmpty(lookup, "PERF_FAILURE_RATE"); ok {
		v, err := strconv.ParseFloat(val, 64)
		if err != nil {
			return fmt.Errorf("invalid PERF_FAILURE_RATE %q: %w", val, err)
		}
		cfg.failureRate = v
	}
	if val, ok := lookupNonEmpty(lookup, "PERF_URL"); ok {
		cfg.baseURL = val
	}
	if val, ok := lookupNonEmpty(lookup, "PERF_TASK_TYPE"); ok {
		cfg.taskType = val
	}
	if val, ok := lookupNonEmpty(lookup, "PERF_CONCURRENCY"); ok {
		v, err := strconv.Atoi(val)
		if err != nil {
			return fmt.Errorf("invalid PERF_CONCURRENCY %q: %w", val, err)
		}
		cfg.concurrency = v
	}
	if val, ok := lookupNonEmpty(lookup, "PERF_POLL_INTERVAL"); ok {
		v, err := time.ParseDuration(val)
		if err != nil {
			return fmt.Errorf("invalid PERF_POLL_INTERVAL %q: %w", val, err)
		}
		cfg.pollInterval = v
	}
	return nil
}

func (c config) validate() error {
	if c.tasks < 0 {
		return fmt.Errorf("-tasks / PERF_TASKS must be >= 0 (got %d)", c.tasks)
	}
	if c.tasksPerSec < 0 {
		return fmt.Errorf("-tasks-per-sec / PERF_TASKS_PER_SEC must be >= 0 (got %d)", c.tasksPerSec)
	}
	if c.duration < 0 {
		return fmt.Errorf("-duration / PERF_DURATION must be >= 0 (got %s)", c.duration)
	}
	sustainedCount := sustainedTaskCount(c.tasksPerSec, c.duration)
	if c.tasks == 0 && sustainedCount == 0 {
		return errors.New("total tasks to submit must be greater than 0 (set PERF_TASKS > 0 or both PERF_TASKS_PER_SEC > 0 and PERF_DURATION > 0)")
	}
	if math.IsNaN(c.failureRate) || math.IsInf(c.failureRate, 0) || c.failureRate < 0 || c.failureRate > 100 {
		return fmt.Errorf("-failure-rate / PERF_FAILURE_RATE must be between 0 and 100 (got %v)", c.failureRate)
	}
	if c.taskType == "" {
		return errors.New("-type / PERF_TASK_TYPE cannot be empty")
	}
	if c.concurrency <= 0 {
		return fmt.Errorf("-concurrency / PERF_CONCURRENCY must be > 0 (got %d)", c.concurrency)
	}
	if c.pollInterval <= 0 {
		return fmt.Errorf("-poll-interval / PERF_POLL_INTERVAL must be > 0 (got %s)", c.pollInterval)
	}
	return nil
}

func sustainedTaskCount(tasksPerSec int, duration time.Duration) int {
	if tasksPerSec <= 0 || duration <= 0 {
		return 0
	}
	return int(math.Round(float64(tasksPerSec) * duration.Seconds()))
}

func lookupNonEmpty(lookup func(string) (string, bool), key string) (string, bool) {
	if lookup == nil {
		return "", false
	}
	raw, ok := lookup(key)
	if !ok {
		return "", false
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false
	}
	return trimmed, true
}

func normalizeBaseURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("-url cannot be empty")
	}

	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("invalid -url %q: must be an http or https base URL without query or fragment", raw)
	}

	return strings.TrimRight(trimmed, "/"), nil
}

func newHTTPClient(concurrency int) *http.Client {
	if concurrency <= 0 {
		concurrency = defaultMaxConcurrency
	}

	transport := &http.Transport{
		MaxIdleConns:        concurrency * 2,
		MaxIdleConnsPerHost: concurrency * 2,
		IdleConnTimeout:     30 * time.Second,
	}

	return &http.Client{
		Transport: transport,
		Timeout:   defaultRequestTimeout,
	}
}

func buildSubmitPayload(taskType string, failureRatePct float64) ([]byte, error) {
	if taskType == "" {
		taskType = defaultTaskType
	}

	var payloadJSON json.RawMessage
	if failureRatePct > 0 {
		prob := failureRatePct / 100.0
		b, err := json.Marshal(struct {
			FailureProbability float64 `json:"failureProbability"`
		}{
			FailureProbability: prob,
		})
		if err != nil {
			return nil, fmt.Errorf("marshal inner payload: %w", err)
		}
		payloadJSON = b
	} else {
		payloadJSON = json.RawMessage(`{}`)
	}

	body, err := json.Marshal(struct {
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}{
		Type:    taskType,
		Payload: payloadJSON,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal task request: %w", err)
	}
	return body, nil
}

func runBenchmark(ctx context.Context, client *http.Client, cfg config) (results, error) {
	if cfg.taskType == "" {
		cfg.taskType = defaultTaskType
	}
	if cfg.concurrency <= 0 {
		cfg.concurrency = defaultMaxConcurrency
	}
	if cfg.pollInterval <= 0 {
		cfg.pollInterval = defaultPollInterval
	}
	if cfg.metricsSampleInterval <= 0 {
		cfg.metricsSampleInterval = defaultMetricsSampleInterval
	}

	payloadBytes, err := buildSubmitPayload(cfg.taskType, cfg.failureRate)
	if err != nil {
		return results{}, err
	}

	runID := generateRunID()
	endpoint := cfg.baseURL + "/tasks"

	startSnap, hasStartSnap := fetchMetricsSnapshot(ctx, client, cfg.baseURL)
	sampler := startMetricsSampler(ctx, client, cfg.baseURL, cfg.metricsSampleInterval, startSnap, hasStartSnap)

	totalStart := time.Now()

	var allTasks []submittedTask
	var burstSubmissionTime time.Duration
	if cfg.tasks > 0 {
		burstStart := time.Now()
		burstTasks, err := submitBurstTasks(ctx, client, endpoint, runID, 0, cfg.tasks, cfg.concurrency, payloadBytes)
		if err != nil {
			sampler.stop()
			return results{}, fmt.Errorf("submit burst tasks: %w", err)
		}
		burstSubmissionTime = time.Since(burstStart)
		allTasks = append(allTasks, burstTasks...)
	}

	var sustainedSubmissionTime time.Duration
	if sustainedCount := sustainedTaskCount(cfg.tasksPerSec, cfg.duration); sustainedCount > 0 {
		sustainedStart := time.Now()
		sustainedTasks, err := submitSustainedTasks(ctx, client, endpoint, runID, cfg.tasks, cfg.tasksPerSec, cfg.duration, cfg.concurrency, payloadBytes)
		if err != nil {
			sampler.stop()
			return results{}, fmt.Errorf("submit sustained tasks: %w", err)
		}
		sustainedSubmissionTime = time.Since(sustainedStart)
		allTasks = append(allTasks, sustainedTasks...)
	}

	stats, err := pollUntilDone(ctx, client, cfg.baseURL, allTasks, cfg.concurrency, cfg.pollInterval)
	if err != nil {
		sampler.stop()
		return results{}, fmt.Errorf("poll task statuses: %w", err)
	}
	totalTime := time.Since(totalStart)

	endSnap, hasEndSnap := fetchMetricsSnapshot(ctx, client, cfg.baseURL)
	memSamples := sampler.stop()
	if hasEndSnap && endSnap.hasMemory {
		memSamples = append(memSamples, endSnap.memBytes)
	}

	res := results{
		submitted:               len(allTasks),
		completed:               stats.completed,
		failed:                  stats.failed,
		retried:                 stats.retried,
		burstSubmissionTime:     burstSubmissionTime,
		sustainedSubmissionTime: sustainedSubmissionTime,
		totalTime:               totalTime,
	}

	if len(stats.latencies) > 0 {
		res.hasLatency = true
		res.avgLatency, res.p95Latency, res.p99Latency = computeLatencyStats(stats.latencies)
	}

	if hasStartSnap && hasEndSnap && startSnap.hasCPU && endSnap.hasCPU {
		wallSecs := endSnap.wallTime.Sub(startSnap.wallTime).Seconds()
		deltaCPU := endSnap.cpuSeconds - startSnap.cpuSeconds
		cores := endSnap.gomaxprocs
		if cores <= 0 {
			cores = startSnap.gomaxprocs
		}
		if cores <= 0 {
			cores = float64(runtime.NumCPU())
		}
		if wallSecs > 0 && cores > 0 && deltaCPU >= 0 {
			res.hasCPU = true
			res.cpuUtilizationPct = (deltaCPU / (wallSecs * cores)) * 100.0
		}
	}

	if len(memSamples) > 0 {
		res.hasMemory = true
		res.avgMemoryBytes, res.peakMemoryBytes = computeMemoryStats(memSamples)
	}

	return res, nil
}

func submitBurstTasks(
	ctx context.Context,
	client *http.Client,
	endpoint string,
	runID string,
	startIdx int,
	count int,
	concurrency int,
	payloadBytes []byte,
) ([]submittedTask, error) {
	tasks := make([]submittedTask, count)

	err := runBounded(ctx, count, concurrency, func(reqCtx context.Context, i int) error {
		idx := startIdx + i
		idempotencyKey := fmt.Sprintf("perf-%s-%d", runID, idx)
		submittedAt := time.Now()
		id, err := submitOneTask(reqCtx, client, endpoint, idempotencyKey, payloadBytes)
		if err != nil {
			return fmt.Errorf("task %d: %w", idx, err)
		}
		tasks[i] = submittedTask{id: id, submittedAt: submittedAt}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return tasks, nil
}

func submitSustainedTasks(
	ctx context.Context,
	client *http.Client,
	endpoint string,
	runID string,
	startIdx int,
	tasksPerSec int,
	duration time.Duration,
	concurrency int,
	payloadBytes []byte,
) ([]submittedTask, error) {
	count := sustainedTaskCount(tasksPerSec, duration)
	if count <= 0 {
		return nil, nil
	}
	if concurrency <= 0 {
		concurrency = 1
	}
	if concurrency > count {
		concurrency = count
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	tasks := make([]submittedTask, count)
	jobs := make(chan int, concurrency)

	var firstErr error
	var errOnce sync.Once
	var wg sync.WaitGroup

	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				if runCtx.Err() != nil {
					return
				}
				idx := startIdx + i
				idempotencyKey := fmt.Sprintf("perf-%s-%d", runID, idx)
				submittedAt := time.Now()
				id, err := submitOneTask(runCtx, client, endpoint, idempotencyKey, payloadBytes)
				if err != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("task %d: %w", idx, err)
						cancel()
					})
					return
				}
				tasks[i] = submittedTask{id: id, submittedAt: submittedAt}
			}
		}()
	}

	sustainedStart := time.Now()
	intervalNs := float64(time.Second) / float64(tasksPerSec)

dispatchLoop:
	for i := 0; i < count; i++ {
		if i > 0 {
			target := sustainedStart.Add(time.Duration(float64(i) * intervalNs))
			if wait := time.Until(target); wait > 0 {
				if !sleepWithContext(runCtx, wait) {
					break dispatchLoop
				}
			}
		}
		select {
		case <-runCtx.Done():
			break dispatchLoop
		case jobs <- i:
		}
	}
	close(jobs)
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return tasks, nil
}

func submitOneTask(
	ctx context.Context,
	client *http.Client,
	endpoint string,
	idempotencyKey string,
	body []byte,
) (string, error) {
	headers := map[string]string{
		"Content-Type":    "application/json",
		"Idempotency-Key": idempotencyKey,
	}

	var decoded submitResponse
	err := doJSONRequest(
		ctx,
		client,
		http.MethodPost,
		endpoint,
		body,
		headers,
		[]int{http.StatusAccepted, http.StatusOK},
		&decoded,
	)
	if err != nil {
		return "", err
	}
	if decoded.ID == "" {
		return "", errors.New("response missing task id")
	}

	return decoded.ID, nil
}

type pollStats struct {
	completed int
	failed    int
	retried   int
	latencies []time.Duration
}

func pollUntilDone(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	tasks []submittedTask,
	concurrency int,
	pollInterval time.Duration,
) (pollStats, error) {
	remaining := make([]submittedTask, len(tasks))
	copy(remaining, tasks)

	var stats pollStats

	for len(remaining) > 0 {
		responses := make([]taskStatusResponse, len(remaining))
		observedTimes := make([]time.Time, len(remaining))

		err := runBounded(ctx, len(remaining), concurrency, func(reqCtx context.Context, idx int) error {
			resp, err := fetchTaskStatus(reqCtx, client, baseURL, remaining[idx].id)
			if err != nil {
				return fmt.Errorf("task %s: %w", remaining[idx].id, err)
			}
			responses[idx] = resp
			observedTimes[idx] = time.Now()
			return nil
		})
		if err != nil {
			return stats, err
		}

		nextRemaining := remaining[:0]
		for idx, resp := range responses {
			switch resp.Status {
			case statusCompleted:
				stats.completed++
				if resp.Attempts > 1 {
					stats.retried++
				}
				stats.latencies = append(stats.latencies, measureTaskLatency(remaining[idx], resp, observedTimes[idx]))
			case statusFailed:
				stats.failed++
				if resp.Attempts > 1 {
					stats.retried++
				}
			default:
				nextRemaining = append(nextRemaining, remaining[idx])
			}
		}
		remaining = nextRemaining

		if len(remaining) == 0 {
			break
		}

		if !sleepWithContext(ctx, pollInterval) {
			return stats, ctx.Err()
		}
	}

	return stats, nil
}

func measureTaskLatency(t submittedTask, resp taskStatusResponse, observedAt time.Time) time.Duration {
	if resp.CreatedAt != nil && resp.CompletedAt != nil && !resp.CompletedAt.Before(*resp.CreatedAt) {
		return resp.CompletedAt.Sub(*resp.CreatedAt)
	}
	lat := observedAt.Sub(t.submittedAt)
	if lat < 0 {
		return 0
	}
	return lat
}

func fetchTaskStatus(ctx context.Context, client *http.Client, baseURL, taskID string) (taskStatusResponse, error) {
	endpoint := baseURL + "/tasks/" + url.PathEscape(taskID)

	var decoded taskStatusResponse
	err := doJSONRequest(
		ctx,
		client,
		http.MethodGet,
		endpoint,
		nil,
		nil,
		[]int{http.StatusOK},
		&decoded,
	)
	if err != nil {
		return taskStatusResponse{}, err
	}
	if decoded.Status == "" {
		return taskStatusResponse{}, errors.New("response missing task status")
	}

	return decoded, nil
}

type metricsSampler struct {
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	mem    []float64
}

func startMetricsSampler(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	interval time.Duration,
	initial metricsSnapshot,
	hasInitial bool,
) *metricsSampler {
	sCtx, cancel := context.WithCancel(ctx)
	s := &metricsSampler{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	if hasInitial && initial.hasMemory {
		s.mem = append(s.mem, initial.memBytes)
	}

	go func() {
		defer close(s.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-sCtx.Done():
				return
			case <-ticker.C:
				snap, ok := fetchMetricsSnapshot(sCtx, client, baseURL)
				if ok && snap.hasMemory {
					s.mu.Lock()
					s.mem = append(s.mem, snap.memBytes)
					s.mu.Unlock()
				}
			}
		}
	}()

	return s
}

func (s *metricsSampler) stop() []float64 {
	s.cancel()
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]float64, len(s.mem))
	copy(out, s.mem)
	return out
}

func fetchMetricsSnapshot(ctx context.Context, client *http.Client, baseURL string) (metricsSnapshot, bool) {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, baseURL+"/metrics", nil)
	if err != nil {
		return metricsSnapshot{}, false
	}
	resp, err := client.Do(req)
	if err != nil {
		return metricsSnapshot{}, false
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return metricsSnapshot{}, false
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	if err != nil {
		return metricsSnapshot{}, false
	}

	snap := parsePrometheusMetrics(string(body), time.Now())
	if !snap.hasCPU && !snap.hasMemory {
		return metricsSnapshot{}, false
	}
	return snap, true
}

func parsePrometheusMetrics(body string, now time.Time) metricsSnapshot {
	snap := metricsSnapshot{wallTime: now}
	var fallbackSysMem float64
	var hasFallbackSysMem bool

	scanner := bufio.NewScanner(strings.NewReader(body))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		name := fields[0]
		if idx := strings.IndexByte(name, '{'); idx >= 0 {
			name = name[:idx]
		}
		val, err := strconv.ParseFloat(fields[1], 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}

		switch name {
		case "process_cpu_seconds_total":
			snap.cpuSeconds = val
			snap.hasCPU = true
		case "process_resident_memory_bytes":
			snap.memBytes = val
			snap.hasMemory = true
		case "go_memstats_sys_bytes":
			fallbackSysMem = val
			hasFallbackSysMem = true
		case "go_sched_gomaxprocs_threads":
			snap.gomaxprocs = val
		}
	}

	if !snap.hasMemory && hasFallbackSysMem {
		snap.memBytes = fallbackSysMem
		snap.hasMemory = true
	}

	return snap
}

func computeLatencyStats(latencies []time.Duration) (avg, p95, p99 time.Duration) {
	if len(latencies) == 0 {
		return 0, 0, 0
	}

	sorted := make([]time.Duration, len(latencies))
	copy(sorted, latencies)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	avg = time.Duration(int64(sum) / int64(len(sorted)))
	p95 = percentileDuration(sorted, 0.95)
	p99 = percentileDuration(sorted, 0.99)
	return avg, p95, p99
}

func percentileDuration(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func computeMemoryStats(samples []float64) (avgBytes, peakBytes float64) {
	if len(samples) == 0 {
		return 0, 0
	}
	var sum float64
	peak := samples[0]
	for _, v := range samples {
		sum += v
		if v > peak {
			peak = v
		}
	}
	return sum / float64(len(samples)), peak
}

func doJSONRequest(
	ctx context.Context,
	client *http.Client,
	method string,
	endpoint string,
	reqBody []byte,
	headers map[string]string,
	expectedStatuses []int,
	out any,
) error {
	reqCtx, cancel := context.WithTimeout(ctx, defaultRequestTimeout)
	defer cancel()

	var bodyReader io.Reader
	if reqBody != nil {
		bodyReader = bytes.NewReader(reqBody)
	}

	req, err := http.NewRequestWithContext(reqCtx, method, endpoint, bodyReader)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}

	statusOK := false
	for _, want := range expectedStatuses {
		if resp.StatusCode == want {
			statusOK = true
			break
		}
	}
	if !statusOK {
		return fmt.Errorf("unexpected status %d: %s", resp.StatusCode, truncateErrorBody(respBytes))
	}

	if err := json.Unmarshal(respBytes, out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}

	return nil
}

// runBounded processes indices [0, total) using at most concurrency goroutines.
func runBounded(ctx context.Context, total, concurrency int, fn func(context.Context, int) error) error {
	if total <= 0 {
		return nil
	}
	if concurrency <= 0 {
		concurrency = 1
	}
	if concurrency > total {
		concurrency = total
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var next atomic.Int64
	var firstErr error
	var errOnce sync.Once
	var wg sync.WaitGroup

	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if runCtx.Err() != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= total {
					return
				}
				if err := fn(runCtx, idx); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}

	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func printResults(out io.Writer, res results) {
	throughput := 0.0
	if res.totalTime > 0 {
		throughput = float64(res.completed+res.failed) / res.totalTime.Seconds()
	}

	const mib = 1024 * 1024

	fmt.Fprintln(out, "Performance Test Results")
	fmt.Fprintln(out, "-------------------------")
	fmt.Fprintf(out, "Tasks submitted:           %d\n", res.submitted)
	fmt.Fprintf(out, "Tasks completed:           %d\n", res.completed)
	fmt.Fprintf(out, "Tasks failed:              %d\n", res.failed)
	fmt.Fprintf(out, "Retried tasks:             %d\n", res.retried)
	fmt.Fprintf(out, "Burst submission time:     %.2f seconds\n", res.burstSubmissionTime.Seconds())
	fmt.Fprintf(out, "Sustained submission time: %.2f seconds\n", res.sustainedSubmissionTime.Seconds())
	fmt.Fprintf(out, "Total execution time:      %.2f seconds (from submission start until all tasks finish)\n", res.totalTime.Seconds())
	fmt.Fprintf(out, "Throughput:                %.2f tasks/sec\n", throughput)

	if res.hasLatency {
		fmt.Fprintf(out, "Avg latency:               %.2f ms\n", float64(res.avgLatency)/float64(time.Millisecond))
		fmt.Fprintf(out, "P95 latency:               %.2f ms\n", float64(res.p95Latency)/float64(time.Millisecond))
		fmt.Fprintf(out, "P99 latency:               %.2f ms\n", float64(res.p99Latency)/float64(time.Millisecond))
	} else {
		fmt.Fprintln(out, "Avg latency:               N/A")
		fmt.Fprintln(out, "P95 latency:               N/A")
		fmt.Fprintln(out, "P99 latency:               N/A")
	}

	if res.hasCPU {
		fmt.Fprintf(out, "CPU utilization:           %.2f%%\n", res.cpuUtilizationPct)
	} else {
		fmt.Fprintln(out, "CPU utilization:           N/A")
	}

	if res.hasMemory {
		fmt.Fprintf(out, "Memory utilization:        %.2f MiB (peak: %.2f MiB)\n", res.avgMemoryBytes/mib, res.peakMemoryBytes/mib)
	} else {
		fmt.Fprintln(out, "Memory utilization:        N/A")
	}
}

func generateRunID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

func truncateErrorBody(data []byte) string {
	if len(data) > maxErrorBodyBytes {
		data = data[:maxErrorBodyBytes]
	}
	return strings.TrimSpace(string(data))
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
