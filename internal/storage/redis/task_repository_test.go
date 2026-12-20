package redis_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/HaseethVardhan/go-task-queue/internal/api"
	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/metrics"
	"github.com/HaseethVardhan/go-task-queue/internal/service"
	"github.com/HaseethVardhan/go-task-queue/internal/simulation"
	"github.com/HaseethVardhan/go-task-queue/internal/storage"
	redisstore "github.com/HaseethVardhan/go-task-queue/internal/storage/redis"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/repotest"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
	"github.com/HaseethVardhan/go-task-queue/internal/worker"
)

func openTestRedis(t *testing.T) *goredis.Client {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping redis integration test in short mode")
	}

	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cfg := redisstore.DefaultConfig()
	cfg.Addr = addr
	cfg.Password = os.Getenv("REDIS_PASSWORD")

	client, err := redisstore.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("connect to redis (%s): %v", addr, err)
	}

	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close redis: %v", err)
		}
	})

	return client
}

func cleanupPrefix(t *testing.T, client *goredis.Client, prefix string) {
	t.Helper()
	ctx := context.Background()
	var cursor uint64
	for {
		keys, nextCursor, err := client.Scan(ctx, cursor, prefix+"*", 200).Result()
		if err != nil {
			t.Errorf("scan prefix %q: %v", prefix, err)
			return
		}
		if len(keys) > 0 {
			if err := client.Del(ctx, keys...).Err(); err != nil {
				t.Errorf("delete keys for prefix %q: %v", prefix, err)
			}
		}
		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}
}

func TestRedisContract(t *testing.T) {
	client := openTestRedis(t)

	repotest.RunSuite(t, func(t *testing.T) (storage.TaskRepository, func()) {
		prefix := fmt.Sprintf("gotask:contract:%d:", time.Now().UnixNano())
		repo := redisstore.NewTaskRepository(client).WithKeyPrefix(prefix)
		return repo, func() {
			cleanupPrefix(t, client, prefix)
		}
	})

	repotest.RunObservabilitySuite(t, func(t *testing.T, m repotest.RepoMetrics, logBuf *bytes.Buffer) (storage.TaskRepository, func()) {
		prefix := fmt.Sprintf("gotask:contract-obs:%d:", time.Now().UnixNano())
		repo := redisstore.NewTaskRepository(client).
			WithKeyPrefix(prefix).
			WithMetrics(m).
			WithLogger(logging.New(logBuf))
		return repo, func() {
			cleanupPrefix(t, client, prefix)
		}
	})
}

type mockRedisOpMetrics struct {
	mu               sync.Mutex
	failed           []string
	recoveries       int
	opPhaseDurations map[string]map[string][]time.Duration
}

func (m *mockRedisOpMetrics) TaskFailed(taskType string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed = append(m.failed, taskType)
}

func (m *mockRedisOpMetrics) WorkerLeaseRecovered() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recoveries++
}

func (m *mockRedisOpMetrics) ObserveDBOperationPhaseDuration(operation, phase string, duration time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.opPhaseDurations == nil {
		m.opPhaseDurations = make(map[string]map[string][]time.Duration)
	}
	if m.opPhaseDurations[operation] == nil {
		m.opPhaseDurations[operation] = make(map[string][]time.Duration)
	}
	m.opPhaseDurations[operation][phase] = append(m.opPhaseDurations[operation][phase], duration)
}

func TestRedisTaskRepository_OperationLatencies(t *testing.T) {
	client := openTestRedis(t)
	prefix := fmt.Sprintf("gotask:oplat:%d:", time.Now().UnixNano())
	t.Cleanup(func() { cleanupPrefix(t, client, prefix) })

	m := &mockRedisOpMetrics{}
	repo := redisstore.NewTaskRepository(client).WithKeyPrefix(prefix).WithMetrics(m)
	ctx := context.Background()

	id := fmt.Sprintf("op-lat-%d", time.Now().UnixNano())
	_, created, err := repo.CreateOrGet(ctx, task.Task{
		ID:             id,
		Type:           "demo",
		Payload:        json.RawMessage(`{}`),
		IdempotencyKey: id,
	})
	if err != nil || !created {
		t.Fatalf("CreateOrGet() = (%v, %v), want created=true err=nil", created, err)
	}

	claimed, ok, err := repo.ClaimNext(ctx, "op-lat-worker", 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("ClaimNext() = (%v, %v), want ok=true err=nil", ok, err)
	}

	if err := repo.RenewLease(ctx, claimed.ID, "op-lat-worker", claimed.FencingToken, 10*time.Second); err != nil {
		t.Fatalf("RenewLease() error = %v", err)
	}

	if err := repo.Complete(ctx, claimed.ID, "op-lat-worker", claimed.FencingToken); err != nil {
		t.Fatalf("Complete() error = %v", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for _, op := range []string{"create_or_get", "claim_next", "renew_lease", "complete"} {
		for _, phase := range []string{"query_exec", "total"} {
			if len(m.opPhaseDurations[op][phase]) == 0 {
				t.Errorf("expected at least one recorded duration for (%q, %q)", op, phase)
			}
		}
	}
}

func TestRedisEndToEnd_APIWorkerRetryDLQAndGracefulShutdown(t *testing.T) {
	client := openTestRedis(t)
	prefix := fmt.Sprintf("gotask:e2e:%d:", time.Now().UnixNano())
	t.Cleanup(func() { cleanupPrefix(t, client, prefix) })

	collector := metrics.New().WithRedisPoolStats(client)
	repo := redisstore.NewTaskRepository(client).WithKeyPrefix(prefix).WithMetrics(collector)

	mux := http.NewServeMux()
	svc := service.NewTaskService(repo).WithMetrics(collector)
	apiHandler := api.NewHandler(svc, repo).
		WithBackend("redis").
		WithMetricsHandler(collector.Handler())
	apiHandler.RegisterRoutes(mux)

	// Verify /health reports backend=redis.
	healthRec := httptest.NewRecorder()
	mux.ServeHTTP(healthRec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if healthRec.Code != http.StatusOK {
		t.Fatalf("GET /health status = %d", healthRec.Code)
	}
	var healthResp map[string]string
	if err := json.Unmarshal(healthRec.Body.Bytes(), &healthResp); err != nil {
		t.Fatalf("decode /health: %v", err)
	}
	if healthResp["backend"] != "redis" {
		t.Errorf("GET /health backend = %q, want redis", healthResp["backend"])
	}

	// Submit email.send task with idempotency key.
	idemKey := fmt.Sprintf("redis-e2e-email-%d", time.Now().UnixNano())
	body := []byte(`{"type":"email.send","payload":{"minDurationMs":0,"maxDurationMs":0,"to":"redis@example.com"}}`)
	req := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewReader(body))
	req.Header.Set("Idempotency-Key", idemKey)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /tasks status = %d, want 202 (body=%s)", rec.Code, rec.Body.String())
	}
	var submitResp struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &submitResp); err != nil {
		t.Fatalf("decode submit response: %v", err)
	}

	simReg := handler.NewRegistry()
	if err := simulation.RegisterHandlers(simReg, repo); err != nil {
		t.Fatalf("RegisterHandlers() error = %v", err)
	}
	realEmailHandler, err := simReg.Get("email.send")
	if err != nil {
		t.Fatalf("Get(email.send) error = %v", err)
	}

	// Fail once retryably, then fail permanently -> DLQ -> manual retry -> complete.
	var calls atomic.Int32
	var forcePerm atomic.Bool
	forcePerm.Store(true)

	reg := handler.NewRegistry()
	if err := reg.Register("email.send", func(ctx context.Context, tk task.Task) error {
		c := calls.Add(1)
		if err := realEmailHandler(ctx, tk); err != nil {
			return err
		}
		if c == 1 {
			return task.NewRetryableError(errors.New("transient smtp error"))
		}
		if forcePerm.Load() {
			return task.NewPermanentError(errors.New("permanent bounce"))
		}
		return nil
	}); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	wCtx, cancel := context.WithCancel(context.Background())
	w := worker.New(1, repo, reg).
		WithWorkerID("redis-e2e-worker").
		WithRetryPolicy(task.RetryPolicy{
			MaxAttempts: 5,
			BaseDelay:   5 * time.Millisecond,
			MaxDelay:    15 * time.Millisecond,
		}).
		WithPollIntervals(10*time.Millisecond, 50*time.Millisecond).
		WithMetrics(collector)

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Start(wCtx)
	}()

	waitStatus := func(want task.Status) task.Task {
		deadline := time.Now().Add(4 * time.Second)
		for {
			got, err := repo.GetByID(context.Background(), submitResp.ID)
			if err == nil && got.Status == want {
				return got
			}
			if time.Now().After(deadline) {
				t.Fatalf("task %s did not reach %q (last=%+v, err=%v)", submitResp.ID, want, got, err)
			}
			time.Sleep(15 * time.Millisecond)
		}
	}

	failed := waitStatus(task.StatusFailed)
	if failed.Attempts != 2 {
		t.Errorf("failed.Attempts = %d, want 2", failed.Attempts)
	}

	// Manually retry from DLQ, allow next execution to succeed.
	forcePerm.Store(false)
	retryRec := httptest.NewRecorder()
	mux.ServeHTTP(retryRec, httptest.NewRequest(http.MethodPost, "/dlq/"+submitResp.ID+"/retry", nil))
	if retryRec.Code != http.StatusOK {
		t.Fatalf("POST /dlq/%s/retry status = %d", submitResp.ID, retryRec.Code)
	}

	completed := waitStatus(task.StatusCompleted)
	if completed.Attempts != 1 {
		t.Errorf("completed.Attempts = %d, want 1", completed.Attempts)
	}

	cancel()
	<-done

	// Verify execution idempotency prevented duplicate email delivery record.
	inserted, err := repo.RecordEmailDelivery(context.Background(), submitResp.ID, submitResp.ID, json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("RecordEmailDelivery() error = %v", err)
	}
	if inserted {
		t.Error("expected email delivery key to already exist after task execution")
	}
}

func TestRedisTaskRepository_RestartRecovery(t *testing.T) {
	client := openTestRedis(t)

	// Locate repo root containing compose.yaml so docker compose works regardless of cwd.
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", "..", ".."))
	if _, err := os.Stat(filepath.Join(repoRoot, "compose.yaml")); err != nil {
		t.Skipf("compose.yaml not found at %s: %v", repoRoot, err)
	}

	checkCmd := exec.Command("docker", "info", "--format", "{{.ServerVersion}}")
	if out, err := checkCmd.CombinedOutput(); err != nil {
		t.Skipf("docker daemon not accessible in current environment (%v): %s", err, string(out))
	}

	prefix := fmt.Sprintf("gotask:restart:%d:", time.Now().UnixNano())
	t.Cleanup(func() {
		addr := os.Getenv("REDIS_ADDR")
		if addr == "" {
			addr = "localhost:6379"
		}
		cfg := redisstore.DefaultConfig()
		cfg.Addr = addr
		cfg.Password = os.Getenv("REDIS_PASSWORD")
		if c, err := redisstore.Open(context.Background(), cfg); err == nil {
			cleanupPrefix(t, c, prefix)
			_ = c.Close()
		}
	})

	repo := redisstore.NewTaskRepository(client).WithKeyPrefix(prefix)
	ctx := context.Background()

	// 1. Pending task
	pendingID := "restart-pending-1"
	if err := repo.Create(ctx, task.Task{
		ID:             pendingID,
		Type:           "demo",
		Payload:        json.RawMessage(`{"kind":"pending"}`),
		IdempotencyKey: "restart-idem-pending",
	}); err != nil {
		t.Fatalf("Create(pending) error = %v", err)
	}

	// 2. Processing task (short lease so it recovers after restart)
	procID := "restart-processing-1"
	if err := repo.Create(ctx, task.Task{
		ID:          procID,
		Type:        "demo",
		Payload:     json.RawMessage(`{"kind":"processing"}`),
		AvailableAt: time.Now().Add(-10 * time.Second),
	}); err != nil {
		t.Fatalf("Create(processing) error = %v", err)
	}
	claimedProc, ok, err := repo.ClaimNext(ctx, "crashed-before-restart", 150*time.Millisecond)
	if err != nil || !ok || claimedProc.ID != procID {
		t.Fatalf("ClaimNext(processing) = (ok=%v, id=%q, err=%v)", ok, claimedProc.ID, err)
	}

	// 3. Delayed retry task
	retryID := "restart-retry-1"
	if err := repo.Create(ctx, task.Task{
		ID:          retryID,
		Type:        "demo",
		Payload:     json.RawMessage(`{"kind":"retry"}`),
		AvailableAt: time.Now().Add(-5 * time.Second),
	}); err != nil {
		t.Fatalf("Create(retry) error = %v", err)
	}
	claimedRetry, ok, err := repo.ClaimNext(ctx, "worker-retry", task.DefaultLeaseDuration)
	if err != nil || !ok || claimedRetry.ID != retryID {
		t.Fatalf("ClaimNext(retry) = (ok=%v, id=%q, err=%v)", ok, claimedRetry.ID, err)
	}
	if err := repo.ScheduleRetry(ctx, retryID, "worker-retry", claimedRetry.FencingToken, time.Now().Add(400*time.Millisecond), "transient"); err != nil {
		t.Fatalf("ScheduleRetry() error = %v", err)
	}

	// Restart Redis container (triggers clean AOF/RDB flush + reload from docker volume).
	restartCmd := exec.Command("docker", "compose", "restart", "redis")
	restartCmd.Dir = repoRoot
	if out, err := restartCmd.CombinedOutput(); err != nil {
		t.Fatalf("docker compose restart redis failed: %v\n%s", err, string(out))
	}

	// Reconnect fresh client and repository after restart.
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	cfg := redisstore.DefaultConfig()
	cfg.Addr = addr
	cfg.Password = os.Getenv("REDIS_PASSWORD")

	var client2 *goredis.Client
	deadline := time.Now().Add(15 * time.Second)
	for {
		cCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		c, err := redisstore.Open(cCtx, cfg)
		cancel()
		if err == nil {
			client2 = c
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("redis did not come back up after restart: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	defer client2.Close()

	repo2 := redisstore.NewTaskRepository(client2).WithKeyPrefix(prefix)

	// Verify all tasks survived restart with exact statuses.
	for _, tc := range []struct {
		id     string
		status task.Status
	}{
		{pendingID, task.StatusPending},
		{procID, task.StatusProcessing},
		{retryID, task.StatusRetryWait},
	} {
		got, err := repo2.GetByID(ctx, tc.id)
		if err != nil {
			t.Fatalf("GetByID(%s) after restart error = %v", tc.id, err)
		}
		if got.Status != tc.status {
			t.Errorf("task %s status after restart = %q, want %q", tc.id, got.Status, tc.status)
		}
	}

	// Verify idempotency key survived restart.
	dup, created, err := repo2.CreateOrGet(ctx, task.Task{
		ID:             "restart-dup",
		Type:           "demo",
		Payload:        json.RawMessage(`{"kind":"pending"}`),
		IdempotencyKey: "restart-idem-pending",
	})
	if err != nil || created || dup.ID != pendingID {
		t.Errorf("idempotency after restart = (id=%q, created=%v, err=%v), want (%q, false, nil)", dup.ID, created, err, pendingID)
	}

	// Wait past delayed retry & processing lease expiry, then claim and complete all tasks.
	time.Sleep(500 * time.Millisecond)
	seen := make(map[string]bool)
	for i := 0; i < 3; i++ {
		c, ok, err := repo2.ClaimNext(ctx, "post-restart-worker", task.DefaultLeaseDuration)
		if err != nil {
			t.Fatalf("post-restart ClaimNext() error = %v", err)
		}
		if !ok {
			break
		}
		seen[c.ID] = true
		if err := repo2.Complete(ctx, c.ID, "post-restart-worker", c.FencingToken); err != nil {
			t.Fatalf("Complete(%s) error = %v", c.ID, err)
		}
	}

	for _, id := range []string{pendingID, procID, retryID} {
		if !seen[id] {
			t.Errorf("task %s was not claimed and completed after restart", id)
		}
	}
}
