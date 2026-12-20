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
	defaultMaxPollConcurrency    = 10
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

type taskPhase uint8

const (
	phaseBurst taskPhase = iota
	phaseSustained
)

type config struct {
	backend               string
	tasks                 int
	tasksPerSec           int
	duration              time.Duration
	failureRate           float64 // Percentage in [0, 100], mapped to failureProbability = failureRate / 100.
	baseURL               string
	taskType              string
	concurrency           int
	pollConcurrency       int
	pollInterval          time.Duration
	metricsSampleInterval time.Duration
}

type latencyStats struct {
	avg time.Duration
	p50 time.Duration
	p95 time.Duration
	p99 time.Duration
	max time.Duration
}

type results struct {
	storageBackend             string
	submitted                  int
	completed                  int
	failed                     int
	retriedTasks               int
	totalRetryAttempts         int
	totalAttempts              int
	burstSubmissionTime        time.Duration
	sustainedSubmissionTime    time.Duration
	sustainedTargetRate        float64
	sustainedAchievedRate      float64
	hasScheduleLag             bool
	avgScheduleLag             time.Duration
	p95ScheduleLag             time.Duration
	maxScheduleLag             time.Duration
	serverExecutionTime        time.Duration
	totalTime                  time.Duration
	hasSubmitLatency           bool
	submitLatency              latencyStats
	hasLatency                 bool
	latency                    latencyStats
	hasCompletedLatency        bool
	completedLatency           latencyStats
	hasFailedLatency           bool
	failedLatency              latencyStats
	hasBurstLatency            bool
	burstLatency               latencyStats
	hasSustainedLatency        bool
	sustainedLatency           latencyStats
	hasObservedLatency         bool
	observedLatency            latencyStats
	hasExecLatency             bool
	execAvgLatency             time.Duration
	execP95Latency             time.Duration
	execP99Latency             time.Duration
	hasServerMetrics           bool
	serverSubmittedDelta       float64
	serverCompletedDelta       float64
	serverFailedDelta          float64
	serverRetriedDelta         float64
	serverLeaseRecoveriesDelta float64
	hasCPUCores                bool
	avgCPUCores                float64
	peakCPUCores               float64
	hasCPU                     bool
	cpuUtilizationPct          float64
	peakCPUUtilizationPct      float64
	cpuGomaxprocs              int
	hasMemory                  bool
	avgMemoryBytes             float64
	peakMemoryBytes            float64
	memMetricLabel             string
	hasDBStats                 bool
	dbPool                     dbPoolStats
	hasDBOpStats               bool
	dbOps                      []dbOpLatencyStats
	hasPGActivity              bool
	pgActivity                 pgActivityStats
	hasRedisPoolStats          bool
	redisPool                  redisPoolStats
}

type redisPoolStats struct {
	hitsDelta       int64
	missesDelta     int64
	timeoutsDelta   int64
	staleConnsDelta int64
	avgTotalConns   float64
	peakTotalConns  int
	avgIdleConns    float64
	minIdleConns    int
	peakIdleConns   int
}

type dbPoolSample struct {
	elapsed           time.Duration
	maxOpen           int
	open              int
	inUse             int
	idle              int
	waitCountTotal    int64
	waitCountDelta    int64
	waitDurationTotal time.Duration
	waitDurationDelta time.Duration
}

type dbPoolStats struct {
	maxOpenConns      int
	avgOpenConns      float64
	peakOpenConns     int
	avgInUseConns     float64
	peakInUseConns    int
	avgIdleConns      float64
	minIdleConns      int
	peakIdleConns     int
	waitCountDelta    int64
	waitDurationDelta time.Duration
	maxIdleClosed     int64
	maxIdleTimeClosed int64
	maxLifetimeClosed int64
	samples           []dbPoolSample
}

type dbOpPhaseStats struct {
	phase     string
	count     int64
	totalTime time.Duration
	avg       time.Duration
	p50       time.Duration
	p95       time.Duration
	p99       time.Duration
}

type dbOpLatencyStats struct {
	operation string
	label     string
	phases    []dbOpPhaseStats
}

type pgActivityRow struct {
	state         string
	waitEventType string
	waitEvent     string
	count         int64
}

type pgWaitEventSummary struct {
	name string
	avg  float64
	peak int64
}

type pgActivitySample struct {
	elapsed    time.Duration
	total      int64
	running    int64
	lockWait   int64
	otherWait  int64
	idle       int64
	idleInTx   int64
	waitEvents string
}

type pgActivityStats struct {
	avgTotal      float64
	peakTotal     int64
	avgRunning    float64
	peakRunning   int64
	avgLockWait   float64
	peakLockWait  int64
	avgOtherWait  float64
	peakOtherWait int64
	avgIdle       float64
	peakIdle      int64
	avgIdleInTx   float64
	peakIdleInTx  int64
	waitEvents    []pgWaitEventSummary
	samples       []pgActivitySample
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
	phase       taskPhase
	scheduledAt time.Time
	submittedAt time.Time
	submitDone  time.Time
}

type dbOpKey struct {
	operation string
	phase     string
}

type histSnapshot struct {
	count      float64
	sumSeconds float64
	buckets    map[float64]float64
}

type metricsSnapshot struct {
	wallTime            time.Time
	hasCPU              bool
	cpuSeconds          float64
	hasMemory           bool
	memBytes            float64
	memMetricLabel      string
	gomaxprocs          float64
	hasTaskMetrics      bool
	tasksSubmitted      float64
	tasksCompleted      float64
	tasksFailed         float64
	tasksRetried        float64
	leaseRecoveries     float64
	hasExecHist         bool
	execCount           float64
	execSumSeconds      float64
	execBuckets         map[float64]float64
	hasDBStats          bool
	dbMaxOpenConns      float64
	dbOpenConns         float64
	dbInUseConns        float64
	dbIdleConns         float64
	dbWaitCount         float64
	dbWaitDurationSecs  float64
	dbMaxIdleClosed     float64
	dbMaxIdleTimeClosed float64
	dbMaxLifetimeClosed float64
	dbOpHists           map[dbOpKey]*histSnapshot
	hasPGActivity       bool
	pgActivity          []pgActivityRow
	hasRedisPoolStats   bool
	redisHits           float64
	redisMisses         float64
	redisTimeouts       float64
	redisTotalConns     float64
	redisIdleConns      float64
	redisStaleConns     float64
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
	backend := fs.String("backend", cfg.backend, "expected storage backend label (env: STORAGE_BACKEND; auto-detected from /health if unset)")
	concurrency := fs.Int("concurrency", cfg.concurrency, "max concurrent HTTP submission requests (env: PERF_CONCURRENCY)")
	pollConcurrency := fs.Int("poll-concurrency", cfg.pollConcurrency, "max concurrent task status polling requests; 0 = min(concurrency, 10) (env: PERF_POLL_CONCURRENCY)")
	pollInterval := fs.Duration("poll-interval", cfg.pollInterval, "poll interval while waiting for task completion (env: PERF_POLL_INTERVAL)")

	if err := fs.Parse(args); err != nil {
		return config{}, err
	}

	cfg.tasks = *tasks
	cfg.tasksPerSec = *tasksPerSec
	cfg.duration = *duration
	cfg.failureRate = *failureRate
	cfg.taskType = strings.TrimSpace(*taskType)
	cfg.backend = strings.ToLower(strings.TrimSpace(*backend))
	cfg.concurrency = *concurrency
	cfg.pollConcurrency = *pollConcurrency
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
	if val, ok := lookupNonEmpty(lookup, "PERF_POLL_CONCURRENCY"); ok {
		v, err := strconv.Atoi(val)
		if err != nil {
			return fmt.Errorf("invalid PERF_POLL_CONCURRENCY %q: %w", val, err)
		}
		cfg.pollConcurrency = v
	}
	if val, ok := lookupNonEmpty(lookup, "PERF_POLL_INTERVAL"); ok {
		v, err := time.ParseDuration(val)
		if err != nil {
			return fmt.Errorf("invalid PERF_POLL_INTERVAL %q: %w", val, err)
		}
		cfg.pollInterval = v
	}
	if val, ok := lookupNonEmpty(lookup, "STORAGE_BACKEND"); ok {
		cfg.backend = strings.ToLower(val)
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
	if c.pollConcurrency < 0 {
		return fmt.Errorf("-poll-concurrency / PERF_POLL_CONCURRENCY must be >= 0 (got %d)", c.pollConcurrency)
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
	pollConc := effectivePollConcurrency(cfg.concurrency, cfg.pollConcurrency)

	payloadBytes, err := buildSubmitPayload(cfg.taskType, cfg.failureRate)
	if err != nil {
		return results{}, err
	}

	runID := generateRunID()
	endpoint := cfg.baseURL + "/tasks"
	detectedBackend := fetchHealthBackend(ctx, client, cfg.baseURL)
	if detectedBackend == "" {
		detectedBackend = cfg.backend
	}

	startSnap, hasStartSnap := fetchMetricsSnapshot(ctx, client, cfg.baseURL, cfg.taskType)
	sampler := startMetricsSampler(ctx, client, cfg.baseURL, cfg.taskType, cfg.metricsSampleInterval, startSnap, hasStartSnap)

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
	sustainedCount := sustainedTaskCount(cfg.tasksPerSec, cfg.duration)
	if sustainedCount > 0 {
		sustainedStart := time.Now()
		sustainedTasks, err := submitSustainedTasks(ctx, client, endpoint, runID, cfg.tasks, cfg.tasksPerSec, cfg.duration, cfg.concurrency, payloadBytes)
		if err != nil {
			sampler.stop()
			return results{}, fmt.Errorf("submit sustained tasks: %w", err)
		}
		sustainedSubmissionTime = time.Since(sustainedStart)
		allTasks = append(allTasks, sustainedTasks...)
	}

	stats, endSnap, hasEndSnap, extraSnaps, totalTime, err := waitAndCollectStats(
		ctx,
		client,
		cfg.baseURL,
		cfg.taskType,
		allTasks,
		pollConc,
		cfg.pollInterval,
		totalStart,
		startSnap,
		hasStartSnap,
		sampler,
	)
	if err != nil {
		return results{}, err
	}

	res := results{
		storageBackend:          detectedBackend,
		submitted:               len(allTasks),
		completed:               stats.completed,
		failed:                  stats.failed,
		retriedTasks:            stats.retriedTasks,
		totalRetryAttempts:      stats.totalRetryAttempts,
		totalAttempts:           stats.totalAttempts,
		burstSubmissionTime:     burstSubmissionTime,
		sustainedSubmissionTime: sustainedSubmissionTime,
		totalTime:               totalTime,
	}

	if sustainedCount > 0 {
		res.sustainedTargetRate = float64(cfg.tasksPerSec)
		if sustainedSubmissionTime > 0 {
			res.sustainedAchievedRate = float64(sustainedCount) / sustainedSubmissionTime.Seconds()
		}
		var lags []time.Duration
		for _, t := range allTasks {
			if t.phase == phaseSustained && !t.scheduledAt.IsZero() {
				lag := t.submittedAt.Sub(t.scheduledAt)
				if lag < 0 {
					lag = 0
				}
				lags = append(lags, lag)
			}
		}
		if len(lags) > 0 {
			lagStats := computeLatencyStats(lags)
			res.hasScheduleLag = true
			res.avgScheduleLag = lagStats.avg
			res.p95ScheduleLag = lagStats.p95
			res.maxScheduleLag = lagStats.max
		}
	}

	submitLatencies := make([]time.Duration, 0, len(allTasks))
	for _, t := range allTasks {
		if !t.submitDone.Before(t.submittedAt) {
			submitLatencies = append(submitLatencies, t.submitDone.Sub(t.submittedAt))
		}
	}
	if len(submitLatencies) > 0 {
		res.hasSubmitLatency = true
		res.submitLatency = computeLatencyStats(submitLatencies)
	}

	if stats.hasMinCreated && stats.hasMaxCompleted && stats.maxCompletedAt.After(stats.minCreatedAt) {
		res.serverExecutionTime = stats.maxCompletedAt.Sub(stats.minCreatedAt)
	}

	if len(stats.latencies) > 0 {
		res.hasLatency = true
		res.latency = computeLatencyStats(stats.latencies)
	}
	if len(stats.completedLatencies) > 0 {
		res.hasCompletedLatency = true
		res.completedLatency = computeLatencyStats(stats.completedLatencies)
	}
	if len(stats.failedLatencies) > 0 {
		res.hasFailedLatency = true
		res.failedLatency = computeLatencyStats(stats.failedLatencies)
	}
	if cfg.tasks > 0 && sustainedCount > 0 {
		if len(stats.burstLatencies) > 0 {
			res.hasBurstLatency = true
			res.burstLatency = computeLatencyStats(stats.burstLatencies)
		}
		if len(stats.sustainedLatencies) > 0 {
			res.hasSustainedLatency = true
			res.sustainedLatency = computeLatencyStats(stats.sustainedLatencies)
		}
	}
	if !res.hasLatency && len(stats.observedLatencies) > 0 {
		res.hasObservedLatency = true
		res.observedLatency = computeLatencyStats(stats.observedLatencies)
	}

	if hasEndSnap && endSnap.hasTaskMetrics {
		res.hasServerMetrics = true
		res.serverSubmittedDelta = math.Max(0, endSnap.tasksSubmitted-startSnap.tasksSubmitted)
		res.serverCompletedDelta = math.Max(0, endSnap.tasksCompleted-startSnap.tasksCompleted)
		res.serverFailedDelta = math.Max(0, endSnap.tasksFailed-startSnap.tasksFailed)
		res.serverRetriedDelta = math.Max(0, endSnap.tasksRetried-startSnap.tasksRetried)
		res.serverLeaseRecoveriesDelta = math.Max(0, endSnap.leaseRecoveries-startSnap.leaseRecoveries)
	}

	if hasEndSnap && endSnap.hasExecHist {
		deltaCount := endSnap.execCount - startSnap.execCount
		deltaSum := endSnap.execSumSeconds - startSnap.execSumSeconds
		if deltaCount > 0 && deltaSum >= 0 {
			res.hasExecLatency = true
			res.execAvgLatency = time.Duration(math.Round((deltaSum / deltaCount) * float64(time.Second)))
			if p95Sec, ok := histogramQuantile(startSnap.execBuckets, endSnap.execBuckets, 0.95); ok {
				res.execP95Latency = time.Duration(math.Round(p95Sec * float64(time.Second)))
			}
			if p99Sec, ok := histogramQuantile(startSnap.execBuckets, endSnap.execBuckets, 0.99); ok {
				res.execP99Latency = time.Duration(math.Round(p99Sec * float64(time.Second)))
			}
		}
	}

	allSnaps := collectOrderedSnapshots(startSnap, hasStartSnap, extraSnaps, endSnap, hasEndSnap)
	cpuStats := computeCPUStats(allSnaps)
	if cpuStats.hasCPUCores {
		res.hasCPUCores = true
		res.avgCPUCores = cpuStats.avgCPUCores
		res.peakCPUCores = cpuStats.peakCPUCores
		res.hasCPU = cpuStats.hasPct
		res.cpuUtilizationPct = cpuStats.avgPct
		res.peakCPUUtilizationPct = cpuStats.peakPct
		res.cpuGomaxprocs = cpuStats.gomaxprocs
	}

	if memAvg, memPeak, memLabel, ok := computeMemoryStats(allSnaps); ok {
		res.hasMemory = true
		res.avgMemoryBytes = memAvg
		res.peakMemoryBytes = memPeak
		res.memMetricLabel = memLabel
	}

	if dbPool, ok := computeDBPoolStats(allSnaps); ok {
		res.hasDBStats = true
		res.dbPool = dbPool
	}

	if dbOps, ok := computeDBOpStats(startSnap, hasStartSnap, endSnap, hasEndSnap); ok {
		res.hasDBOpStats = true
		res.dbOps = dbOps
	}

	if pgAct, ok := computePGActivityStats(allSnaps); ok {
		res.hasPGActivity = true
		res.pgActivity = pgAct
	}

	if redisPool, ok := computeRedisPoolStats(allSnaps); ok {
		res.hasRedisPoolStats = true
		res.redisPool = redisPool
		if res.storageBackend == "" {
			res.storageBackend = "redis"
		}
	} else if res.hasDBStats || res.hasPGActivity {
		if res.storageBackend == "" {
			res.storageBackend = "postgres"
		}
	}

	return res, nil
}

func effectivePollConcurrency(submitConcurrency, pollConcurrency int) int {
	if pollConcurrency > 0 {
		return pollConcurrency
	}
	if submitConcurrency <= 0 {
		submitConcurrency = defaultMaxConcurrency
	}
	if submitConcurrency > defaultMaxPollConcurrency {
		return defaultMaxPollConcurrency
	}
	return submitConcurrency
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
		submitDone := time.Now()
		if err != nil {
			return fmt.Errorf("task %d: %w", idx, err)
		}
		tasks[i] = submittedTask{
			id:          id,
			phase:       phaseBurst,
			submittedAt: submittedAt,
			submitDone:  submitDone,
		}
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
	var next atomic.Int64
	var firstErr error
	var errOnce sync.Once
	var wg sync.WaitGroup

	sustainedStart := time.Now()
	intervalNs := float64(time.Second) / float64(tasksPerSec)

	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if runCtx.Err() != nil {
					return
				}
				i := int(next.Add(1) - 1)
				if i >= count {
					return
				}
				scheduledAt := sustainedStart.Add(time.Duration(float64(i) * intervalNs))
				if wait := time.Until(scheduledAt); wait > 0 {
					if !sleepWithContext(runCtx, wait) {
						return
					}
				}
				if runCtx.Err() != nil {
					return
				}

				idx := startIdx + i
				idempotencyKey := fmt.Sprintf("perf-%s-%d", runID, idx)
				submittedAt := time.Now()
				id, err := submitOneTask(runCtx, client, endpoint, idempotencyKey, payloadBytes)
				submitDone := time.Now()
				if err != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("task %d: %w", idx, err)
						cancel()
					})
					return
				}
				tasks[i] = submittedTask{
					id:          id,
					phase:       phaseSustained,
					scheduledAt: scheduledAt,
					submittedAt: submittedAt,
					submitDone:  submitDone,
				}
			}
		}()
	}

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
	completed          int
	failed             int
	retriedTasks       int
	totalRetryAttempts int
	totalAttempts      int
	latencies          []time.Duration
	completedLatencies []time.Duration
	failedLatencies    []time.Duration
	burstLatencies     []time.Duration
	sustainedLatencies []time.Duration
	observedLatencies  []time.Duration
	hasMinCreated      bool
	minCreatedAt       time.Time
	hasMaxCompleted    bool
	maxCompletedAt     time.Time
}

func waitAndCollectStats(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	taskType string,
	allTasks []submittedTask,
	pollConcurrency int,
	pollInterval time.Duration,
	totalStart time.Time,
	startSnap metricsSnapshot,
	hasStartSnap bool,
	sampler *metricsSampler,
) (pollStats, metricsSnapshot, bool, []metricsSnapshot, time.Duration, error) {
	probeSnap, hasProbe := fetchMetricsSnapshot(ctx, client, baseURL, taskType)
	if hasProbe && probeSnap.hasTaskMetrics {
		drainSnap, drainedViaMetrics := waitForDrainViaMetrics(
			ctx,
			client,
			baseURL,
			taskType,
			len(allTasks),
			pollInterval,
			startSnap,
			hasStartSnap,
			probeSnap,
		)
		if drainedViaMetrics {
			totalTime := time.Since(totalStart)
			samplerSnaps := sampler.stop()
			samplerSnaps = append(samplerSnaps, drainSnap)

			stats, remaining, err := collectTaskBatch(ctx, client, baseURL, allTasks, pollConcurrency, pollStats{})
			if err != nil {
				return pollStats{}, metricsSnapshot{}, false, nil, 0, fmt.Errorf("fetch task statuses: %w", err)
			}
			if len(remaining) == 0 {
				return stats, drainSnap, true, samplerSnaps, totalTime, nil
			}

			// Fallback: external concurrent activity may have incremented /metrics counters
			// before all benchmark tasks finished; poll only the remaining tasks.
			stats, err = pollRemainingUntilDone(ctx, client, baseURL, remaining, pollConcurrency, pollInterval, stats)
			if err != nil {
				return pollStats{}, metricsSnapshot{}, false, nil, 0, fmt.Errorf("poll remaining task statuses: %w", err)
			}
			totalTime = time.Since(totalStart)
			endSnap, hasEndSnap := fetchMetricsSnapshot(ctx, client, baseURL, taskType)
			return stats, endSnap, hasEndSnap, samplerSnaps, totalTime, nil
		}
	}

	stats, err := pollUntilDone(ctx, client, baseURL, allTasks, pollConcurrency, pollInterval)
	if err != nil {
		sampler.stop()
		return pollStats{}, metricsSnapshot{}, false, nil, 0, fmt.Errorf("poll task statuses: %w", err)
	}
	totalTime := time.Since(totalStart)
	endSnap, hasEndSnap := fetchMetricsSnapshot(ctx, client, baseURL, taskType)
	samplerSnaps := sampler.stop()
	return stats, endSnap, hasEndSnap, samplerSnaps, totalTime, nil
}

func waitForDrainViaMetrics(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	taskType string,
	targetCount int,
	pollInterval time.Duration,
	startSnap metricsSnapshot,
	hasStartSnap bool,
	initialProbe metricsSnapshot,
) (metricsSnapshot, bool) {
	baseDone := 0.0
	if hasStartSnap && startSnap.hasTaskMetrics {
		baseDone = startSnap.tasksCompleted + startSnap.tasksFailed
	}

	cur := initialProbe
	if (cur.tasksCompleted+cur.tasksFailed)-baseDone >= float64(targetCount) {
		return cur, true
	}

	consecutiveFailures := 0
	for {
		if !sleepWithContext(ctx, pollInterval) {
			return metricsSnapshot{}, false
		}
		snap, ok := fetchMetricsSnapshot(ctx, client, baseURL, taskType)
		if !ok || !snap.hasTaskMetrics {
			consecutiveFailures++
			if consecutiveFailures >= 3 {
				return metricsSnapshot{}, false
			}
			continue
		}
		consecutiveFailures = 0
		cur = snap
		if (cur.tasksCompleted+cur.tasksFailed)-baseDone >= float64(targetCount) {
			return cur, true
		}
	}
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
	return pollRemainingUntilDone(ctx, client, baseURL, remaining, concurrency, pollInterval, pollStats{})
}

func pollRemainingUntilDone(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	remaining []submittedTask,
	concurrency int,
	pollInterval time.Duration,
	stats pollStats,
) (pollStats, error) {
	for len(remaining) > 0 {
		var err error
		stats, remaining, err = collectTaskBatch(ctx, client, baseURL, remaining, concurrency, stats)
		if err != nil {
			return stats, err
		}

		if len(remaining) == 0 {
			break
		}

		if !sleepWithContext(ctx, pollInterval) {
			return stats, ctx.Err()
		}
	}

	return stats, nil
}

func collectTaskBatch(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	tasks []submittedTask,
	concurrency int,
	stats pollStats,
) (pollStats, []submittedTask, error) {
	responses := make([]taskStatusResponse, len(tasks))
	observedTimes := make([]time.Time, len(tasks))

	err := runBounded(ctx, len(tasks), concurrency, func(reqCtx context.Context, idx int) error {
		resp, err := fetchTaskStatus(reqCtx, client, baseURL, tasks[idx].id)
		if err != nil {
			return fmt.Errorf("task %s: %w", tasks[idx].id, err)
		}
		responses[idx] = resp
		observedTimes[idx] = time.Now()
		return nil
	})
	if err != nil {
		return stats, nil, err
	}

	remaining := make([]submittedTask, 0)
	for idx, resp := range responses {
		switch resp.Status {
		case statusCompleted:
			stats.completed++
			recordTerminalTaskStats(&stats, tasks[idx], resp, observedTimes[idx], true)
		case statusFailed:
			stats.failed++
			recordTerminalTaskStats(&stats, tasks[idx], resp, observedTimes[idx], false)
		default:
			remaining = append(remaining, tasks[idx])
		}
	}

	return stats, remaining, nil
}

func recordTerminalTaskStats(
	stats *pollStats,
	t submittedTask,
	resp taskStatusResponse,
	observedAt time.Time,
	isCompleted bool,
) {
	attempts := resp.Attempts
	if attempts < 1 {
		attempts = 1
	}
	stats.totalAttempts += attempts
	if attempts > 1 {
		stats.retriedTasks++
		stats.totalRetryAttempts += attempts - 1
	}

	if resp.CreatedAt != nil {
		if !stats.hasMinCreated || resp.CreatedAt.Before(stats.minCreatedAt) {
			stats.minCreatedAt = *resp.CreatedAt
			stats.hasMinCreated = true
		}
	}
	if resp.CompletedAt != nil {
		if !stats.hasMaxCompleted || resp.CompletedAt.After(stats.maxCompletedAt) {
			stats.maxCompletedAt = *resp.CompletedAt
			stats.hasMaxCompleted = true
		}
	}

	if lat, ok := measureServerSojournLatency(resp); ok {
		stats.latencies = append(stats.latencies, lat)
		if isCompleted {
			stats.completedLatencies = append(stats.completedLatencies, lat)
		} else {
			stats.failedLatencies = append(stats.failedLatencies, lat)
		}
		if t.phase == phaseBurst {
			stats.burstLatencies = append(stats.burstLatencies, lat)
		} else {
			stats.sustainedLatencies = append(stats.sustainedLatencies, lat)
		}
		return
	}

	obsLat := observedAt.Sub(t.submittedAt)
	if obsLat < 0 {
		obsLat = 0
	}
	stats.observedLatencies = append(stats.observedLatencies, obsLat)
}

func measureServerSojournLatency(resp taskStatusResponse) (time.Duration, bool) {
	if resp.CreatedAt != nil && resp.CompletedAt != nil && !resp.CompletedAt.Before(*resp.CreatedAt) {
		return resp.CompletedAt.Sub(*resp.CreatedAt), true
	}
	return 0, false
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
	snaps  []metricsSnapshot
}

func startMetricsSampler(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	taskType string,
	interval time.Duration,
	initial metricsSnapshot,
	hasInitial bool,
) *metricsSampler {
	sCtx, cancel := context.WithCancel(ctx)
	s := &metricsSampler{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	if hasInitial {
		s.snaps = append(s.snaps, initial)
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
				snap, ok := fetchMetricsSnapshot(sCtx, client, baseURL, taskType)
				if ok {
					s.mu.Lock()
					s.snaps = append(s.snaps, snap)
					s.mu.Unlock()
				}
			}
		}
	}()

	return s
}

func (s *metricsSampler) stop() []metricsSnapshot {
	s.cancel()
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]metricsSnapshot, len(s.snaps))
	copy(out, s.snaps)
	return out
}

func fetchMetricsSnapshot(ctx context.Context, client *http.Client, baseURL, taskType string) (metricsSnapshot, bool) {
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

	snap := parsePrometheusMetrics(string(body), time.Now(), taskType)
	if !snap.hasCPU && !snap.hasMemory && !snap.hasTaskMetrics && !snap.hasExecHist && !snap.hasDBStats && len(snap.dbOpHists) == 0 && !snap.hasPGActivity && !snap.hasRedisPoolStats {
		return metricsSnapshot{}, false
	}
	return snap, true
}

func fetchHealthBackend(ctx context.Context, client *http.Client, baseURL string) string {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	var decoded struct {
		Backend string `json:"backend"`
	}
	if err := doJSONRequest(reqCtx, client, http.MethodGet, baseURL+"/health", nil, nil, []int{http.StatusOK}, &decoded); err != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(decoded.Backend))
}

func parsePrometheusMetrics(body string, now time.Time, targetTaskType string) metricsSnapshot {
	snap := metricsSnapshot{
		wallTime:    now,
		execBuckets: make(map[float64]float64),
		dbOpHists:   make(map[dbOpKey]*histSnapshot),
	}
	var fallbackSysMem float64
	var hasFallbackSysMem bool

	getOrCreateDBOpHist := func(op, phase string) *histSnapshot {
		if phase == "" {
			phase = "total"
		}
		k := dbOpKey{operation: op, phase: phase}
		h, ok := snap.dbOpHists[k]
		if !ok {
			h = &histSnapshot{buckets: make(map[float64]float64)}
			snap.dbOpHists[k] = h
		}
		return h
	}

	scanner := bufio.NewScanner(strings.NewReader(body))
	for scanner.Scan() {
		name, labels, val, ok := parsePrometheusLine(scanner.Text())
		if !ok {
			continue
		}

		switch name {
		case "process_cpu_seconds_total":
			snap.cpuSeconds = val
			snap.hasCPU = true
		case "process_resident_memory_bytes":
			snap.memBytes = val
			snap.memMetricLabel = "RSS"
			snap.hasMemory = true
		case "go_memstats_sys_bytes":
			fallbackSysMem = val
			hasFallbackSysMem = true
		case "go_sched_gomaxprocs_threads":
			snap.gomaxprocs = val
		case "worker_lease_recoveries_total":
			snap.leaseRecoveries = val
		case "tasks_submitted_total":
			if matchesTaskType(labels, targetTaskType) {
				snap.tasksSubmitted = val
				snap.hasTaskMetrics = true
			}
		case "tasks_completed_total":
			if matchesTaskType(labels, targetTaskType) {
				snap.tasksCompleted = val
				snap.hasTaskMetrics = true
			}
		case "tasks_failed_total":
			if matchesTaskType(labels, targetTaskType) {
				snap.tasksFailed = val
				snap.hasTaskMetrics = true
			}
		case "tasks_retried_total":
			if matchesTaskType(labels, targetTaskType) {
				snap.tasksRetried = val
				snap.hasTaskMetrics = true
			}
		case "task_execution_duration_seconds_count":
			if matchesTaskType(labels, targetTaskType) {
				snap.execCount = val
				snap.hasExecHist = true
			}
		case "task_execution_duration_seconds_sum":
			if matchesTaskType(labels, targetTaskType) {
				snap.execSumSeconds = val
				snap.hasExecHist = true
			}
		case "task_execution_duration_seconds_bucket":
			if matchesTaskType(labels, targetTaskType) {
				if leStr, ok := labels["le"]; ok {
					le, err := parsePrometheusBucketBound(leStr)
					if err == nil {
						snap.execBuckets[le] = val
						snap.hasExecHist = true
					}
				}
			}
		case "go_sql_max_open_connections":
			snap.dbMaxOpenConns = val
			snap.hasDBStats = true
		case "go_sql_open_connections":
			snap.dbOpenConns = val
			snap.hasDBStats = true
		case "go_sql_in_use_connections":
			snap.dbInUseConns = val
			snap.hasDBStats = true
		case "go_sql_idle_connections":
			snap.dbIdleConns = val
			snap.hasDBStats = true
		case "go_sql_wait_count_total":
			snap.dbWaitCount = val
			snap.hasDBStats = true
		case "go_sql_wait_duration_seconds_total":
			snap.dbWaitDurationSecs = val
			snap.hasDBStats = true
		case "go_sql_max_idle_closed_total":
			snap.dbMaxIdleClosed = val
			snap.hasDBStats = true
		case "go_sql_max_idle_time_closed_total":
			snap.dbMaxIdleTimeClosed = val
			snap.hasDBStats = true
		case "go_sql_max_lifetime_closed_total":
			snap.dbMaxLifetimeClosed = val
			snap.hasDBStats = true
		case "db_operation_duration_seconds_count":
			if op := labels["operation"]; op != "" {
				getOrCreateDBOpHist(op, labels["phase"]).count = val
			}
		case "db_operation_duration_seconds_sum":
			if op := labels["operation"]; op != "" {
				getOrCreateDBOpHist(op, labels["phase"]).sumSeconds = val
			}
		case "db_operation_duration_seconds_bucket":
			if op := labels["operation"]; op != "" {
				if leStr, ok := labels["le"]; ok {
					if le, err := parsePrometheusBucketBound(leStr); err == nil {
						getOrCreateDBOpHist(op, labels["phase"]).buckets[le] = val
					}
				}
			}
		case "pg_stat_activity_sessions":
			snap.pgActivity = append(snap.pgActivity, pgActivityRow{
				state:         labels["state"],
				waitEventType: labels["wait_event_type"],
				waitEvent:     labels["wait_event"],
				count:         int64(math.Round(val)),
			})
			snap.hasPGActivity = true
		case "redis_pool_hits_total":
			snap.redisHits = val
			snap.hasRedisPoolStats = true
		case "redis_pool_misses_total":
			snap.redisMisses = val
			snap.hasRedisPoolStats = true
		case "redis_pool_timeouts_total":
			snap.redisTimeouts = val
			snap.hasRedisPoolStats = true
		case "redis_pool_total_connections":
			snap.redisTotalConns = val
			snap.hasRedisPoolStats = true
		case "redis_pool_idle_connections":
			snap.redisIdleConns = val
			snap.hasRedisPoolStats = true
		case "redis_pool_stale_connections_total":
			snap.redisStaleConns = val
			snap.hasRedisPoolStats = true
		}
	}

	if !snap.hasMemory && hasFallbackSysMem {
		snap.memBytes = fallbackSysMem
		snap.memMetricLabel = "Go Sys"
		snap.hasMemory = true
	}

	return snap
}

func matchesTaskType(labels map[string]string, target string) bool {
	if target == "" {
		return true
	}
	if len(labels) == 0 {
		return true
	}
	tt, ok := labels["task_type"]
	if !ok {
		return true
	}
	return tt == target
}

func parsePrometheusBucketBound(s string) (float64, error) {
	if s == "+Inf" {
		return math.Inf(1), nil
	}
	return strconv.ParseFloat(s, 64)
}

func parsePrometheusLine(raw string) (string, map[string]string, float64, bool) {
	line := strings.TrimSpace(raw)
	if line == "" || strings.HasPrefix(line, "#") {
		return "", nil, 0, false
	}

	var name string
	var labels map[string]string
	var rest string

	braceIdx := strings.IndexByte(line, '{')
	spaceIdx := strings.IndexAny(line, " \t")

	if braceIdx > 0 && (spaceIdx < 0 || braceIdx < spaceIdx) {
		name = line[:braceIdx]
		inQuote := false
		escaped := false
		closeIdx := -1
		for i := braceIdx + 1; i < len(line); i++ {
			c := line[i]
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' && inQuote {
				escaped = true
				continue
			}
			if c == '"' {
				inQuote = !inQuote
				continue
			}
			if c == '}' && !inQuote {
				closeIdx = i
				break
			}
		}
		if closeIdx < 0 {
			return "", nil, 0, false
		}
		labels = parsePrometheusLabels(line[braceIdx+1 : closeIdx])
		rest = strings.TrimSpace(line[closeIdx+1:])
	} else {
		if spaceIdx <= 0 {
			return "", nil, 0, false
		}
		name = line[:spaceIdx]
		rest = strings.TrimSpace(line[spaceIdx+1:])
	}

	if rest == "" {
		return "", nil, 0, false
	}
	valFields := strings.Fields(rest)
	if len(valFields) == 0 {
		return "", nil, 0, false
	}
	val, err := strconv.ParseFloat(valFields[0], 64)
	if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
		return "", nil, 0, false
	}
	return name, labels, val, true
}

func parsePrometheusLabels(raw string) map[string]string {
	labels := make(map[string]string)
	i := 0
	for i < len(raw) {
		for i < len(raw) && (raw[i] == ',' || raw[i] == ' ' || raw[i] == '\t') {
			i++
		}
		if i >= len(raw) {
			break
		}
		eq := strings.IndexByte(raw[i:], '=')
		if eq <= 0 {
			break
		}
		key := strings.TrimSpace(raw[i : i+eq])
		i += eq + 1
		for i < len(raw) && (raw[i] == ' ' || raw[i] == '\t') {
			i++
		}
		if i >= len(raw) || raw[i] != '"' {
			break
		}
		i++ // skip opening quote
		var sb strings.Builder
		escaped := false
		for i < len(raw) {
			c := raw[i]
			i++
			if escaped {
				switch c {
				case 'n':
					sb.WriteByte('\n')
				default:
					sb.WriteByte(c)
				}
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
				continue
			}
			if c == '"' {
				break
			}
			sb.WriteByte(c)
		}
		if key != "" {
			labels[key] = sb.String()
		}
	}
	return labels
}

func histogramQuantile(startBuckets, endBuckets map[float64]float64, q float64) (float64, bool) {
	if len(endBuckets) == 0 {
		return 0, false
	}

	bounds := make([]float64, 0, len(endBuckets))
	var infBound float64
	hasInf := false
	for b := range endBuckets {
		if math.IsInf(b, 1) {
			hasInf = true
			infBound = b
			continue
		}
		bounds = append(bounds, b)
	}
	sort.Float64s(bounds)
	if hasInf {
		bounds = append(bounds, infBound)
	}
	if len(bounds) == 0 {
		return 0, false
	}

	deltaCount := func(b float64) float64 {
		d := endBuckets[b] - startBuckets[b]
		if d < 0 {
			return 0
		}
		return d
	}

	total := deltaCount(bounds[len(bounds)-1])
	if total <= 0 {
		return 0, false
	}

	rank := q * total
	prevBound := 0.0
	prevCount := 0.0
	for _, b := range bounds {
		cnt := deltaCount(b)
		if cnt >= rank {
			if math.IsInf(b, 1) {
				return prevBound, true
			}
			bucketCount := cnt - prevCount
			if bucketCount <= 0 {
				return b, true
			}
			return prevBound + (b-prevBound)*((rank-prevCount)/bucketCount), true
		}
		prevBound = b
		prevCount = cnt
	}
	return bounds[len(bounds)-1], true
}

func collectOrderedSnapshots(
	startSnap metricsSnapshot,
	hasStartSnap bool,
	extraSnaps []metricsSnapshot,
	endSnap metricsSnapshot,
	hasEndSnap bool,
) []metricsSnapshot {
	snaps := make([]metricsSnapshot, 0, len(extraSnaps)+2)
	if hasStartSnap {
		snaps = append(snaps, startSnap)
	}
	snaps = append(snaps, extraSnaps...)
	if hasEndSnap {
		snaps = append(snaps, endSnap)
	}
	if len(snaps) <= 1 {
		return snaps
	}
	sort.SliceStable(snaps, func(i, j int) bool {
		return snaps[i].wallTime.Before(snaps[j].wallTime)
	})
	deduped := snaps[:0]
	for _, s := range snaps {
		if len(deduped) > 0 && deduped[len(deduped)-1].wallTime.Equal(s.wallTime) {
			deduped[len(deduped)-1] = s
			continue
		}
		deduped = append(deduped, s)
	}
	return deduped
}

type cpuStats struct {
	hasCPUCores  bool
	avgCPUCores  float64
	peakCPUCores float64
	hasPct       bool
	avgPct       float64
	peakPct      float64
	gomaxprocs   int
}

func computeCPUStats(snaps []metricsSnapshot) cpuStats {
	cpuSnaps := make([]metricsSnapshot, 0, len(snaps))
	for _, s := range snaps {
		if s.hasCPU {
			cpuSnaps = append(cpuSnaps, s)
		}
	}
	if len(cpuSnaps) < 2 {
		return cpuStats{}
	}

	// Trim trailing purely-idle intervals if multiple intervals exist so poll lag
	// after completion does not dilute average CPU utilization.
	for len(cpuSnaps) > 2 {
		last := cpuSnaps[len(cpuSnaps)-1]
		prev := cpuSnaps[len(cpuSnaps)-2]
		if last.cpuSeconds == prev.cpuSeconds &&
			(!last.hasTaskMetrics || (last.tasksCompleted == prev.tasksCompleted && last.tasksFailed == prev.tasksFailed)) {
			cpuSnaps = cpuSnaps[:len(cpuSnaps)-1]
		} else {
			break
		}
	}

	first := cpuSnaps[0]
	last := cpuSnaps[len(cpuSnaps)-1]
	totalWallSecs := last.wallTime.Sub(first.wallTime).Seconds()
	totalDeltaCPU := last.cpuSeconds - first.cpuSeconds
	if totalWallSecs <= 0 || totalDeltaCPU < 0 {
		return cpuStats{}
	}

	avgCores := totalDeltaCPU / totalWallSecs
	peakCores := avgCores

	const minWindow = 50 * time.Millisecond
	winStart := cpuSnaps[0]
	for i := 1; i < len(cpuSnaps); i++ {
		cur := cpuSnaps[i]
		dt := cur.wallTime.Sub(winStart.wallTime)
		if dt < minWindow && i < len(cpuSnaps)-1 {
			continue
		}
		dCPU := cur.cpuSeconds - winStart.cpuSeconds
		if dt > 0 && dCPU >= 0 {
			rate := dCPU / dt.Seconds()
			if rate > peakCores {
				peakCores = rate
			}
		}
		winStart = cur
	}
	if peakCores < avgCores {
		peakCores = avgCores
	}

	gomaxprocs := last.gomaxprocs
	if gomaxprocs <= 0 {
		gomaxprocs = first.gomaxprocs
	}

	out := cpuStats{
		hasCPUCores:  true,
		avgCPUCores:  avgCores,
		peakCPUCores: peakCores,
	}
	if gomaxprocs > 0 {
		out.hasPct = true
		out.gomaxprocs = int(math.Round(gomaxprocs))
		out.avgPct = (avgCores / gomaxprocs) * 100.0
		out.peakPct = (peakCores / gomaxprocs) * 100.0
	}
	return out
}

func computeLatencyStats(latencies []time.Duration) latencyStats {
	if len(latencies) == 0 {
		return latencyStats{}
	}

	sorted := make([]time.Duration, len(latencies))
	copy(sorted, latencies)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	return latencyStats{
		avg: time.Duration(int64(sum) / int64(len(sorted))),
		p50: percentileDuration(sorted, 0.50),
		p95: percentileDuration(sorted, 0.95),
		p99: percentileDuration(sorted, 0.99),
		max: sorted[len(sorted)-1],
	}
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

func computeMemoryStats(snaps []metricsSnapshot) (avgBytes, peakBytes float64, label string, ok bool) {
	memSnaps := make([]metricsSnapshot, 0, len(snaps))
	for _, s := range snaps {
		if s.hasMemory {
			memSnaps = append(memSnaps, s)
			if label == "" && s.memMetricLabel != "" {
				label = s.memMetricLabel
			}
		}
	}
	if len(memSnaps) == 0 {
		return 0, 0, "", false
	}
	if label == "" {
		label = "RSS"
	}

	peak := memSnaps[0].memBytes
	for _, s := range memSnaps[1:] {
		if s.memBytes > peak {
			peak = s.memBytes
		}
	}

	if len(memSnaps) == 1 {
		return memSnaps[0].memBytes, peak, label, true
	}

	totalSecs := memSnaps[len(memSnaps)-1].wallTime.Sub(memSnaps[0].wallTime).Seconds()
	if totalSecs <= 0 {
		var sum float64
		for _, s := range memSnaps {
			sum += s.memBytes
		}
		return sum / float64(len(memSnaps)), peak, label, true
	}

	var area float64
	for i := 1; i < len(memSnaps); i++ {
		dt := memSnaps[i].wallTime.Sub(memSnaps[i-1].wallTime).Seconds()
		if dt > 0 {
			area += 0.5 * (memSnaps[i-1].memBytes + memSnaps[i].memBytes) * dt
		}
	}
	return area / totalSecs, peak, label, true
}

func timeWeightedSnapshotAvg(snaps []metricsSnapshot, value func(metricsSnapshot) float64) float64 {
	if len(snaps) == 0 {
		return 0
	}
	if len(snaps) == 1 {
		return value(snaps[0])
	}
	totalSecs := snaps[len(snaps)-1].wallTime.Sub(snaps[0].wallTime).Seconds()
	if totalSecs <= 0 {
		var sum float64
		for _, s := range snaps {
			sum += value(s)
		}
		return sum / float64(len(snaps))
	}
	var area float64
	for i := 1; i < len(snaps); i++ {
		dt := snaps[i].wallTime.Sub(snaps[i-1].wallTime).Seconds()
		if dt > 0 {
			area += 0.5 * (value(snaps[i-1]) + value(snaps[i])) * dt
		}
	}
	return area / totalSecs
}

func nonNegDeltaInt64(end, start float64) int64 {
	d := end - start
	if d <= 0 {
		return 0
	}
	return int64(math.Round(d))
}

func nonNegDeltaDuration(endSecs, startSecs float64) time.Duration {
	d := endSecs - startSecs
	if d <= 0 {
		return 0
	}
	return time.Duration(math.Round(d * float64(time.Second)))
}

func computeDBPoolStats(snaps []metricsSnapshot) (dbPoolStats, bool) {
	dbSnaps := make([]metricsSnapshot, 0, len(snaps))
	for _, s := range snaps {
		if s.hasDBStats {
			dbSnaps = append(dbSnaps, s)
		}
	}
	if len(dbSnaps) == 0 {
		return dbPoolStats{}, false
	}

	first := dbSnaps[0]
	last := dbSnaps[len(dbSnaps)-1]

	out := dbPoolStats{
		maxOpenConns:      int(math.Round(last.dbMaxOpenConns)),
		avgOpenConns:      timeWeightedSnapshotAvg(dbSnaps, func(s metricsSnapshot) float64 { return s.dbOpenConns }),
		avgInUseConns:     timeWeightedSnapshotAvg(dbSnaps, func(s metricsSnapshot) float64 { return s.dbInUseConns }),
		avgIdleConns:      timeWeightedSnapshotAvg(dbSnaps, func(s metricsSnapshot) float64 { return s.dbIdleConns }),
		minIdleConns:      int(math.Round(first.dbIdleConns)),
		waitCountDelta:    nonNegDeltaInt64(last.dbWaitCount, first.dbWaitCount),
		waitDurationDelta: nonNegDeltaDuration(last.dbWaitDurationSecs, first.dbWaitDurationSecs),
		maxIdleClosed:     nonNegDeltaInt64(last.dbMaxIdleClosed, first.dbMaxIdleClosed),
		maxIdleTimeClosed: nonNegDeltaInt64(last.dbMaxIdleTimeClosed, first.dbMaxIdleTimeClosed),
		maxLifetimeClosed: nonNegDeltaInt64(last.dbMaxLifetimeClosed, first.dbMaxLifetimeClosed),
		samples:           make([]dbPoolSample, 0, len(dbSnaps)),
	}

	for i, s := range dbSnaps {
		maxOpen := int(math.Round(s.dbMaxOpenConns))
		open := int(math.Round(s.dbOpenConns))
		inUse := int(math.Round(s.dbInUseConns))
		idle := int(math.Round(s.dbIdleConns))

		if maxOpen > out.maxOpenConns {
			out.maxOpenConns = maxOpen
		}
		if open > out.peakOpenConns {
			out.peakOpenConns = open
		}
		if inUse > out.peakInUseConns {
			out.peakInUseConns = inUse
		}
		if idle < out.minIdleConns {
			out.minIdleConns = idle
		}
		if idle > out.peakIdleConns {
			out.peakIdleConns = idle
		}

		var waitCntDelta int64
		var waitDurDelta time.Duration
		if i > 0 {
			prev := dbSnaps[i-1]
			waitCntDelta = nonNegDeltaInt64(s.dbWaitCount, prev.dbWaitCount)
			waitDurDelta = nonNegDeltaDuration(s.dbWaitDurationSecs, prev.dbWaitDurationSecs)
		}

		out.samples = append(out.samples, dbPoolSample{
			elapsed:           s.wallTime.Sub(first.wallTime),
			maxOpen:           maxOpen,
			open:              open,
			inUse:             inUse,
			idle:              idle,
			waitCountTotal:    int64(math.Round(s.dbWaitCount)),
			waitCountDelta:    waitCntDelta,
			waitDurationTotal: time.Duration(math.Round(s.dbWaitDurationSecs * float64(time.Second))),
			waitDurationDelta: waitDurDelta,
		})
	}

	return out, true
}

var trackedDBOperations = []struct {
	key   string
	label string
}{
	{key: "create_or_get", label: "CreateOrGet"},
	{key: "claim_next", label: "ClaimNext"},
	{key: "complete", label: "Task completion"},
	{key: "renew_lease", label: "Heartbeat renewal"},
}

var trackedDBPhases = []string{"conn_acquire", "query_exec", "total"}

func computeDBOpPhaseStats(startH, endH *histSnapshot, phase string) dbOpPhaseStats {
	entry := dbOpPhaseStats{phase: phase}
	if endH == nil {
		return entry
	}
	var startCount, startSum float64
	var startBuckets map[float64]float64
	if startH != nil {
		startCount = startH.count
		startSum = startH.sumSeconds
		startBuckets = startH.buckets
	}
	deltaCount := math.Max(0, endH.count-startCount)
	deltaSum := math.Max(0, endH.sumSeconds-startSum)
	count := int64(math.Round(deltaCount))
	entry.count = count
	if count > 0 {
		entry.totalTime = time.Duration(math.Round(deltaSum * float64(time.Second)))
		entry.avg = time.Duration(math.Round((deltaSum / float64(count)) * float64(time.Second)))
		if p50Sec, ok := histogramQuantile(startBuckets, endH.buckets, 0.50); ok {
			entry.p50 = time.Duration(math.Round(p50Sec * float64(time.Second)))
		}
		if p95Sec, ok := histogramQuantile(startBuckets, endH.buckets, 0.95); ok {
			entry.p95 = time.Duration(math.Round(p95Sec * float64(time.Second)))
		}
		if p99Sec, ok := histogramQuantile(startBuckets, endH.buckets, 0.99); ok {
			entry.p99 = time.Duration(math.Round(p99Sec * float64(time.Second)))
		}
	}
	return entry
}

func computeDBOpStats(
	startSnap metricsSnapshot,
	hasStartSnap bool,
	endSnap metricsSnapshot,
	hasEndSnap bool,
) ([]dbOpLatencyStats, bool) {
	hasAny := (hasEndSnap && len(endSnap.dbOpHists) > 0) || (hasStartSnap && len(startSnap.dbOpHists) > 0)
	if !hasAny || !hasEndSnap {
		return nil, false
	}

	stats := make([]dbOpLatencyStats, 0, len(trackedDBOperations))
	for _, op := range trackedDBOperations {
		phases := make([]dbOpPhaseStats, 0, len(trackedDBPhases))
		for _, phase := range trackedDBPhases {
			k := dbOpKey{operation: op.key, phase: phase}
			var startH *histSnapshot
			if hasStartSnap {
				startH = startSnap.dbOpHists[k]
			}
			endH := endSnap.dbOpHists[k]
			phases = append(phases, computeDBOpPhaseStats(startH, endH, phase))
		}
		stats = append(stats, dbOpLatencyStats{
			operation: op.key,
			label:     op.label,
			phases:    phases,
		})
	}

	return stats, true
}

func computePGActivityStats(snaps []metricsSnapshot) (pgActivityStats, bool) {
	pgSnaps := make([]metricsSnapshot, 0, len(snaps))
	for _, s := range snaps {
		if s.hasPGActivity {
			pgSnaps = append(pgSnaps, s)
		}
	}
	if len(pgSnaps) == 0 {
		return pgActivityStats{}, false
	}

	firstTime := pgSnaps[0].wallTime
	n := float64(len(pgSnaps))

	var out pgActivityStats
	var sumTotal, sumRunning, sumLock, sumOther, sumIdle, sumIdleTx int64
	eventTotals := make(map[string]int64)
	eventPeaks := make(map[string]int64)

	for _, s := range pgSnaps {
		var sampleTotal, sampleRunning, sampleLock, sampleOther, sampleIdle, sampleIdleTx int64
		sampleEvents := make(map[string]int64)

		for _, row := range s.pgActivity {
			sampleTotal += row.count
			switch {
			case row.state == "active" && row.waitEventType == "":
				sampleRunning += row.count
			case row.state == "active" && row.waitEventType == "Lock":
				sampleLock += row.count
				ev := formatPGWaitEvent(row.waitEventType, row.waitEvent)
				sampleEvents[ev] += row.count
			case row.state == "active":
				sampleOther += row.count
				ev := formatPGWaitEvent(row.waitEventType, row.waitEvent)
				sampleEvents[ev] += row.count
			case row.state == "idle":
				sampleIdle += row.count
			case strings.HasPrefix(row.state, "idle in transaction"):
				sampleIdleTx += row.count
			}
		}

		sumTotal += sampleTotal
		sumRunning += sampleRunning
		sumLock += sampleLock
		sumOther += sampleOther
		sumIdle += sampleIdle
		sumIdleTx += sampleIdleTx

		if sampleTotal > out.peakTotal {
			out.peakTotal = sampleTotal
		}
		if sampleRunning > out.peakRunning {
			out.peakRunning = sampleRunning
		}
		if sampleLock > out.peakLockWait {
			out.peakLockWait = sampleLock
		}
		if sampleOther > out.peakOtherWait {
			out.peakOtherWait = sampleOther
		}
		if sampleIdle > out.peakIdle {
			out.peakIdle = sampleIdle
		}
		if sampleIdleTx > out.peakIdleInTx {
			out.peakIdleInTx = sampleIdleTx
		}

		for ev, cnt := range sampleEvents {
			eventTotals[ev] += cnt
			if cnt > eventPeaks[ev] {
				eventPeaks[ev] = cnt
			}
		}

		out.samples = append(out.samples, pgActivitySample{
			elapsed:    s.wallTime.Sub(firstTime),
			total:      sampleTotal,
			running:    sampleRunning,
			lockWait:   sampleLock,
			otherWait:  sampleOther,
			idle:       sampleIdle,
			idleInTx:   sampleIdleTx,
			waitEvents: formatSampleWaitEvents(sampleEvents),
		})
	}

	out.avgTotal = float64(sumTotal) / n
	out.avgRunning = float64(sumRunning) / n
	out.avgLockWait = float64(sumLock) / n
	out.avgOtherWait = float64(sumOther) / n
	out.avgIdle = float64(sumIdle) / n
	out.avgIdleInTx = float64(sumIdleTx) / n

	if len(eventTotals) > 0 {
		out.waitEvents = make([]pgWaitEventSummary, 0, len(eventTotals))
		for ev, tot := range eventTotals {
			out.waitEvents = append(out.waitEvents, pgWaitEventSummary{
				name: ev,
				avg:  float64(tot) / n,
				peak: eventPeaks[ev],
			})
		}
		sort.Slice(out.waitEvents, func(i, j int) bool {
			if out.waitEvents[i].avg != out.waitEvents[j].avg {
				return out.waitEvents[i].avg > out.waitEvents[j].avg
			}
			return out.waitEvents[i].name < out.waitEvents[j].name
		})
	}

	return out, true
}

func computeRedisPoolStats(snaps []metricsSnapshot) (redisPoolStats, bool) {
	rSnaps := make([]metricsSnapshot, 0, len(snaps))
	for _, s := range snaps {
		if s.hasRedisPoolStats {
			rSnaps = append(rSnaps, s)
		}
	}
	if len(rSnaps) == 0 {
		return redisPoolStats{}, false
	}

	first := rSnaps[0]
	last := rSnaps[len(rSnaps)-1]

	out := redisPoolStats{
		hitsDelta:       nonNegDeltaInt64(last.redisHits, first.redisHits),
		missesDelta:     nonNegDeltaInt64(last.redisMisses, first.redisMisses),
		timeoutsDelta:   nonNegDeltaInt64(last.redisTimeouts, first.redisTimeouts),
		staleConnsDelta: nonNegDeltaInt64(last.redisStaleConns, first.redisStaleConns),
		avgTotalConns:   timeWeightedSnapshotAvg(rSnaps, func(s metricsSnapshot) float64 { return s.redisTotalConns }),
		avgIdleConns:    timeWeightedSnapshotAvg(rSnaps, func(s metricsSnapshot) float64 { return s.redisIdleConns }),
		minIdleConns:    int(math.Round(first.redisIdleConns)),
	}

	for _, s := range rSnaps {
		total := int(math.Round(s.redisTotalConns))
		idle := int(math.Round(s.redisIdleConns))
		if total > out.peakTotalConns {
			out.peakTotalConns = total
		}
		if idle < out.minIdleConns {
			out.minIdleConns = idle
		}
		if idle > out.peakIdleConns {
			out.peakIdleConns = idle
		}
	}

	return out, true
}

func formatPGWaitEvent(waitType, waitEvent string) string {
	switch {
	case waitType != "" && waitEvent != "":
		return waitType + ":" + waitEvent
	case waitType != "":
		return waitType
	case waitEvent != "":
		return waitEvent
	default:
		return "unknown"
	}
}

func formatSampleWaitEvents(events map[string]int64) string {
	if len(events) == 0 {
		return "-"
	}
	type kv struct {
		name  string
		count int64
	}
	items := make([]kv, 0, len(events))
	for k, v := range events {
		items = append(items, kv{name: k, count: v})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].count != items[j].count {
			return items[i].count > items[j].count
		}
		return items[i].name < items[j].name
	})
	parts := make([]string, len(items))
	for i, it := range items {
		parts[i] = fmt.Sprintf("%s=%d", it.name, it.count)
	}
	return strings.Join(parts, ", ")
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
	execDur := res.serverExecutionTime
	if execDur <= 0 {
		execDur = res.totalTime
	}

	throughput := 0.0
	if execDur > 0 {
		throughput = float64(res.completed) / execDur.Seconds()
	}

	const mib = 1024 * 1024
	ms := func(d time.Duration) float64 {
		return float64(d) / float64(time.Millisecond)
	}

	fmt.Fprintln(out, "Performance Test Results")
	fmt.Fprintln(out, "-------------------------")
	if res.storageBackend != "" {
		fmt.Fprintf(out, "Storage backend:           %s\n", res.storageBackend)
	}
	fmt.Fprintf(out, "Tasks submitted:           %d\n", res.submitted)
	fmt.Fprintf(out, "Tasks completed:           %d\n", res.completed)
	fmt.Fprintf(out, "Tasks failed:              %d\n", res.failed)
	fmt.Fprintf(out, "Retried tasks:             %d (retries: %d)\n", res.retriedTasks, res.totalRetryAttempts)
	fmt.Fprintf(out, "Burst submission time:     %.2f seconds\n", res.burstSubmissionTime.Seconds())
	fmt.Fprintf(out, "Sustained submission time: %.2f seconds\n", res.sustainedSubmissionTime.Seconds())
	fmt.Fprintf(out, "Total execution time:      %.2f seconds\n", execDur.Seconds())
	fmt.Fprintf(out, "Throughput:                %.2f tasks/sec\n", throughput)

	if res.hasLatency {
		fmt.Fprintf(out, "Avg latency:               %.2f ms\n", ms(res.latency.avg))
		fmt.Fprintf(out, "P50 latency:               %.2f ms\n", ms(res.latency.p50))
		fmt.Fprintf(out, "P95 latency:               %.2f ms\n", ms(res.latency.p95))
		fmt.Fprintf(out, "P99 latency:               %.2f ms\n", ms(res.latency.p99))
	} else if res.hasObservedLatency {
		fmt.Fprintf(out, "Avg latency:               %.2f ms\n", ms(res.observedLatency.avg))
		fmt.Fprintf(out, "P50 latency:               %.2f ms\n", ms(res.observedLatency.p50))
		fmt.Fprintf(out, "P95 latency:               %.2f ms\n", ms(res.observedLatency.p95))
		fmt.Fprintf(out, "P99 latency:               %.2f ms\n", ms(res.observedLatency.p99))
	} else {
		fmt.Fprintln(out, "Avg latency:               N/A")
		fmt.Fprintln(out, "P50 latency:               N/A")
		fmt.Fprintln(out, "P95 latency:               N/A")
		fmt.Fprintln(out, "P99 latency:               N/A")
	}

	if res.hasCPU {
		fmt.Fprintf(out, "CPU utilization:           %.2f%% (peak: %.2f%%)\n", res.cpuUtilizationPct, res.peakCPUUtilizationPct)
	} else if res.hasCPUCores {
		fmt.Fprintf(out, "CPU utilization:           %.2f cores (peak: %.2f cores)\n", res.avgCPUCores, res.peakCPUCores)
	} else {
		fmt.Fprintln(out, "CPU utilization:           N/A")
	}

	if res.hasMemory {
		fmt.Fprintf(out, "Memory utilization:        %.2f MiB (peak: %.2f MiB)\n", res.avgMemoryBytes/mib, res.peakMemoryBytes/mib)
	} else {
		fmt.Fprintln(out, "Memory utilization:        N/A")
	}

	if res.hasDBStats {
		fmt.Fprintln(out)
		fmt.Fprintln(out, "Database Pool Stats")
		fmt.Fprintln(out, "-------------------")
		fmt.Fprintf(out, "Max open connections:      %d\n", res.dbPool.maxOpenConns)
		fmt.Fprintf(out, "Open connections:          avg %.2f (peak: %d)\n", res.dbPool.avgOpenConns, res.dbPool.peakOpenConns)
		fmt.Fprintf(out, "In-use connections:        avg %.2f (peak: %d)\n", res.dbPool.avgInUseConns, res.dbPool.peakInUseConns)
		fmt.Fprintf(out, "Idle connections:          avg %.2f (min: %d, peak: %d)\n", res.dbPool.avgIdleConns, res.dbPool.minIdleConns, res.dbPool.peakIdleConns)
		if res.dbPool.waitCountDelta > 0 {
			avgWait := time.Duration(int64(res.dbPool.waitDurationDelta) / res.dbPool.waitCountDelta)
			fmt.Fprintf(out, "Connection waits:          %d (total: %.2f ms, avg/wait: %.2f ms)\n",
				res.dbPool.waitCountDelta, ms(res.dbPool.waitDurationDelta), ms(avgWait))
		} else {
			fmt.Fprintf(out, "Connection waits:          0 (total: %.2f ms)\n", ms(res.dbPool.waitDurationDelta))
		}
		fmt.Fprintf(out, "Connections closed:        max_idle=%d, max_idle_time=%d, max_lifetime=%d\n",
			res.dbPool.maxIdleClosed, res.dbPool.maxIdleTimeClosed, res.dbPool.maxLifetimeClosed)

		if len(res.dbPool.samples) > 0 {
			fmt.Fprintln(out)
			fmt.Fprintln(out, "Database Pool Samples (1s)")
			fmt.Fprintln(out, "  Elapsed   Open  InUse  Idle  MaxOpen  WaitCount(+d)     WaitTime(+d)")
			for _, s := range res.dbPool.samples {
				fmt.Fprintf(out, "  %6.1fs  %5d  %5d  %4d  %7d  %7d (%+d)  %7.2fms (%+.2fms)\n",
					s.elapsed.Seconds(), s.open, s.inUse, s.idle, s.maxOpen,
					s.waitCountTotal, s.waitCountDelta, ms(s.waitDurationTotal), ms(s.waitDurationDelta))
			}
		}
	}

	if res.hasRedisPoolStats {
		fmt.Fprintln(out)
		fmt.Fprintln(out, "Redis Pool Stats")
		fmt.Fprintln(out, "----------------")
		fmt.Fprintf(out, "Total connections:         avg %.2f (peak: %d)\n", res.redisPool.avgTotalConns, res.redisPool.peakTotalConns)
		fmt.Fprintf(out, "Idle connections:          avg %.2f (min: %d, peak: %d)\n", res.redisPool.avgIdleConns, res.redisPool.minIdleConns, res.redisPool.peakIdleConns)
		fmt.Fprintf(out, "Pool hits / misses:        %d hits, %d misses\n", res.redisPool.hitsDelta, res.redisPool.missesDelta)
		fmt.Fprintf(out, "Pool timeouts / stale:     %d timeouts, %d stale closed\n", res.redisPool.timeoutsDelta, res.redisPool.staleConnsDelta)
	}

	if res.hasDBOpStats {
		fmt.Fprintln(out)
		if res.storageBackend == "redis" {
			fmt.Fprintln(out, "Redis Operation Latencies")
			fmt.Fprintln(out, "-------------------------")
		} else {
			fmt.Fprintln(out, "Database Operation Latencies")
			fmt.Fprintln(out, "----------------------------")
		}
		for _, op := range res.dbOps {
			fmt.Fprintf(out, "  %s:\n", op.label)
			hasAnyPhase := false
			for _, p := range op.phases {
				if p.count > 0 {
					hasAnyPhase = true
					break
				}
			}
			if !hasAnyPhase {
				fmt.Fprintf(out, "    0 ops\n")
				continue
			}
			for _, p := range op.phases {
				phaseLabel := p.phase + ":"
				if p.count == 0 {
					fmt.Fprintf(out, "    %-14s %7d ops\n", phaseLabel, 0)
					continue
				}
				fmt.Fprintf(out, "    %-14s %7d ops | total %7.2f s | avg %8.3f ms | p50 %8.3f ms | p95 %8.3f ms | p99 %8.3f ms\n",
					phaseLabel, p.count, p.totalTime.Seconds(), ms(p.avg), ms(p.p50), ms(p.p95), ms(p.p99))
			}
		}
	}

	if res.hasPGActivity {
		fmt.Fprintln(out)
		fmt.Fprintln(out, "PostgreSQL pg_stat_activity Summary (1s samples)")
		fmt.Fprintln(out, "------------------------------------------------")
		fmt.Fprintf(out, "Total client sessions:     avg %.2f (peak: %d)\n", res.pgActivity.avgTotal, res.pgActivity.peakTotal)
		fmt.Fprintf(out, "Active (executing SQL):    avg %.2f (peak: %d)\n", res.pgActivity.avgRunning, res.pgActivity.peakRunning)
		fmt.Fprintf(out, "Active (waiting on locks): avg %.2f (peak: %d)\n", res.pgActivity.avgLockWait, res.pgActivity.peakLockWait)
		fmt.Fprintf(out, "Active (other waits):      avg %.2f (peak: %d)\n", res.pgActivity.avgOtherWait, res.pgActivity.peakOtherWait)
		fmt.Fprintf(out, "Idle:                      avg %.2f (peak: %d)\n", res.pgActivity.avgIdle, res.pgActivity.peakIdle)
		fmt.Fprintf(out, "Idle in transaction:       avg %.2f (peak: %d)\n", res.pgActivity.avgIdleInTx, res.pgActivity.peakIdleInTx)
		if len(res.pgActivity.waitEvents) > 0 {
			parts := make([]string, len(res.pgActivity.waitEvents))
			for i, ev := range res.pgActivity.waitEvents {
				parts[i] = fmt.Sprintf("%s (avg %.2f, peak %d)", ev.name, ev.avg, ev.peak)
			}
			fmt.Fprintf(out, "Active wait events:        %s\n", strings.Join(parts, ", "))
		} else {
			fmt.Fprintln(out, "Active wait events:        none")
		}

		if len(res.pgActivity.samples) > 0 {
			fmt.Fprintln(out)
			fmt.Fprintln(out, "PostgreSQL pg_stat_activity Samples (1s)")
			fmt.Fprintln(out, "  Elapsed  Total  Running  LockWait  OtherWait  Idle  IdleTx  WaitEvents")
			for _, s := range res.pgActivity.samples {
				fmt.Fprintf(out, "  %6.1fs  %5d  %7d  %8d  %9d  %4d  %6d  %s\n",
					s.elapsed.Seconds(), s.total, s.running, s.lockWait, s.otherWait, s.idle, s.idleInTx, s.waitEvents)
			}
		}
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
