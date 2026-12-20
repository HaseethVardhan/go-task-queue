package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	defaultTaskCount      = 5000
	defaultGoTaskURL      = "http://localhost:8080"
	defaultTaskType       = "email.send"
	defaultMaxConcurrency = 50
	defaultPollInterval   = 500 * time.Millisecond
	defaultRequestTimeout = 10 * time.Second
	maxResponseBodyBytes  = 1 << 20
	maxErrorBodyBytes     = 4 << 10
)

const (
	statusCompleted = "completed"
	statusFailed    = "failed"
)

type config struct {
	tasks        int
	baseURL      string
	taskType     string
	concurrency  int
	pollInterval time.Duration
}

type results struct {
	submitted      int
	completed      int
	failed         int
	submissionTime time.Duration
	totalTime      time.Duration
}

type submitResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

type taskStatusResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

func main() {
	cfg, err := parseFlags(os.Args[1:], os.Stderr)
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

func parseFlags(args []string, errOut io.Writer) (config, error) {
	fs := flag.NewFlagSet("performance", flag.ContinueOnError)
	fs.SetOutput(errOut)

	tasks := fs.Int("tasks", defaultTaskCount, "number of tasks to submit")
	rawURL := fs.String("url", defaultGoTaskURL, "GoTask base URL")
	taskType := fs.String("type", defaultTaskType, "task type to submit")

	if err := fs.Parse(args); err != nil {
		return config{}, err
	}

	if *tasks <= 0 {
		return config{}, fmt.Errorf("-tasks must be greater than 0 (got %d)", *tasks)
	}

	baseURL, err := normalizeBaseURL(*rawURL)
	if err != nil {
		return config{}, err
	}

	trimmedType := strings.TrimSpace(*taskType)
	if trimmedType == "" {
		return config{}, errors.New("-type cannot be empty")
	}

	return config{
		tasks:        *tasks,
		baseURL:      baseURL,
		taskType:     trimmedType,
		concurrency:  defaultMaxConcurrency,
		pollInterval: defaultPollInterval,
	}, nil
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

func runBenchmark(ctx context.Context, client *http.Client, cfg config) (results, error) {
	runID := generateRunID()

	start := time.Now()

	taskIDs, err := submitTasks(ctx, client, cfg.baseURL, cfg.taskType, runID, cfg.tasks, cfg.concurrency)
	if err != nil {
		return results{}, fmt.Errorf("submit tasks: %w", err)
	}
	submissionTime := time.Since(start)

	completed, failed, err := pollUntilDone(ctx, client, cfg.baseURL, taskIDs, cfg.concurrency, cfg.pollInterval)
	if err != nil {
		return results{}, fmt.Errorf("poll task statuses: %w", err)
	}
	totalTime := time.Since(start)

	return results{
		submitted:      len(taskIDs),
		completed:      completed,
		failed:         failed,
		submissionTime: submissionTime,
		totalTime:      totalTime,
	}, nil
}

func submitTasks(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	taskType string,
	runID string,
	count int,
	concurrency int,
) ([]string, error) {
	if taskType == "" {
		taskType = defaultTaskType
	}
	payloadBytes, err := json.Marshal(struct {
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}{
		Type:    taskType,
		Payload: json.RawMessage(`{}`),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal task payload: %w", err)
	}

	endpoint := baseURL + "/tasks"
	taskIDs := make([]string, count)

	err = runBounded(ctx, count, concurrency, func(reqCtx context.Context, idx int) error {
		idempotencyKey := fmt.Sprintf("perf-%s-%d", runID, idx)
		id, err := submitOneTask(reqCtx, client, endpoint, idempotencyKey, payloadBytes)
		if err != nil {
			return fmt.Errorf("task %d: %w", idx, err)
		}
		taskIDs[idx] = id
		return nil
	})
	if err != nil {
		return nil, err
	}

	return taskIDs, nil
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

func pollUntilDone(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	taskIDs []string,
	concurrency int,
	pollInterval time.Duration,
) (int, int, error) {
	remaining := make([]string, len(taskIDs))
	copy(remaining, taskIDs)

	var completed int
	var failed int

	for len(remaining) > 0 {
		statuses := make([]string, len(remaining))

		err := runBounded(ctx, len(remaining), concurrency, func(reqCtx context.Context, idx int) error {
			status, err := fetchTaskStatus(reqCtx, client, baseURL, remaining[idx])
			if err != nil {
				return fmt.Errorf("task %s: %w", remaining[idx], err)
			}
			statuses[idx] = status
			return nil
		})
		if err != nil {
			return completed, failed, err
		}

		nextRemaining := remaining[:0]
		for idx, status := range statuses {
			switch status {
			case statusCompleted:
				completed++
			case statusFailed:
				failed++
			default:
				nextRemaining = append(nextRemaining, remaining[idx])
			}
		}
		remaining = nextRemaining

		if len(remaining) == 0 {
			break
		}

		if !sleepWithContext(ctx, pollInterval) {
			return completed, failed, ctx.Err()
		}
	}

	return completed, failed, nil
}

func fetchTaskStatus(ctx context.Context, client *http.Client, baseURL, taskID string) (string, error) {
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
		return "", err
	}
	if decoded.Status == "" {
		return "", errors.New("response missing task status")
	}

	return decoded.Status, nil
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
		throughput = float64(res.completed) / res.totalTime.Seconds()
	}

	fmt.Fprintln(out, "Performance Test Results")
	fmt.Fprintln(out, "-------------------------")
	fmt.Fprintf(out, "Tasks submitted:       %d\n", res.submitted)
	fmt.Fprintf(out, "Tasks completed:       %d\n", res.completed)
	fmt.Fprintf(out, "Tasks failed:          %d\n", res.failed)
	fmt.Fprintf(out, "Submission time:       %.2f seconds\n", res.submissionTime.Seconds())
	fmt.Fprintf(out, "Total execution time:  %.2f seconds (from submission start until all tasks finish)\n", res.totalTime.Seconds())
	fmt.Fprintf(out, "Throughput:            %.2f tasks/sec\n", throughput)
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
