package repotest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/storage"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

// Factory creates an isolated TaskRepository for a single contract subtest and returns an optional cleanup func.
type Factory func(t *testing.T) (storage.TaskRepository, func())

// ObservabilityFactory creates a TaskRepository wired with metrics and logger for observability contract tests.
type ObservabilityFactory func(t *testing.T, metrics RepoMetrics, logger *bytes.Buffer) (storage.TaskRepository, func())

// RepoMetrics mirrors the repository metrics contract.
type RepoMetrics interface {
	TaskFailed(taskType string)
	WorkerLeaseRecovered()
}

// RunSuite executes the shared storage repository contract suite against any TaskRepository implementation.
func RunSuite(t *testing.T, newRepo Factory) {
	t.Helper()

	t.Run("CreateAndGetByID", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		want := task.Task{
			ID:      uniqueID("create-get"),
			Type:    "demo",
			Payload: json.RawMessage(`{"message":"hello","count":42}`),
		}
		if err := repo.Create(ctx, want); err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		got, err := repo.GetByID(ctx, want.ID)
		if err != nil {
			t.Fatalf("GetByID() error = %v", err)
		}
		if got.ID != want.ID || got.Type != want.Type || got.Status != task.StatusPending {
			t.Fatalf("got = (%q, %q, %q), want (%q, %q, %q)", got.ID, got.Type, got.Status, want.ID, want.Type, task.StatusPending)
		}

		var gotJSON, wantJSON any
		if err := json.Unmarshal(got.Payload, &gotJSON); err != nil {
			t.Fatalf("unmarshal got payload: %v", err)
		}
		if err := json.Unmarshal(want.Payload, &wantJSON); err != nil {
			t.Fatalf("unmarshal want payload: %v", err)
		}
		if !reflect.DeepEqual(gotJSON, wantJSON) {
			t.Errorf("Payload = %s, want %s", got.Payload, want.Payload)
		}
	})

	t.Run("GetByID_NotFound", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		_, err := repo.GetByID(context.Background(), uniqueID("missing"))
		if !errors.Is(err, task.ErrTaskNotFound) {
			t.Fatalf("GetByID() error = %v, want %v", err, task.ErrTaskNotFound)
		}
	})

	t.Run("CreateOrGet_Idempotency", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		idemKey := uniqueID("idem-key")
		first := task.Task{
			ID:             uniqueID("idem-1"),
			Type:           "email.send",
			Payload:        json.RawMessage(`{"a":1,"b":2}`),
			IdempotencyKey: idemKey,
		}

		got1, created1, err := repo.CreateOrGet(ctx, first)
		if err != nil {
			t.Fatalf("first CreateOrGet() error = %v", err)
		}
		if !created1 || got1.ID != first.ID || got1.IdempotencyKey != idemKey {
			t.Fatalf("first CreateOrGet() = (id=%q, key=%q, created=%v)", got1.ID, got1.IdempotencyKey, created1)
		}

		// Equivalent JSON with reordered keys and whitespace must match.
		dup := task.Task{
			ID:             uniqueID("idem-2"),
			Type:           "email.send",
			Payload:        json.RawMessage(`{ "b" : 2, "a" : 1 }`),
			IdempotencyKey: idemKey,
		}
		got2, created2, err := repo.CreateOrGet(ctx, dup)
		if err != nil {
			t.Fatalf("duplicate CreateOrGet() error = %v", err)
		}
		if created2 || got2.ID != first.ID {
			t.Fatalf("duplicate CreateOrGet() = (id=%q, created=%v), want (id=%q, created=false)", got2.ID, created2, first.ID)
		}

		// Different payload must return ErrIdempotencyConflict.
		diffPayload := task.Task{
			ID:             uniqueID("idem-3"),
			Type:           "email.send",
			Payload:        json.RawMessage(`{"a":1,"b":999}`),
			IdempotencyKey: idemKey,
		}
		if _, _, err := repo.CreateOrGet(ctx, diffPayload); !errors.Is(err, task.ErrIdempotencyConflict) {
			t.Errorf("different payload error = %v, want ErrIdempotencyConflict", err)
		}

		// Different type must return ErrIdempotencyConflict.
		diffType := task.Task{
			ID:             uniqueID("idem-4"),
			Type:           "report.generate",
			Payload:        json.RawMessage(`{"a":1,"b":2}`),
			IdempotencyKey: idemKey,
		}
		if _, _, err := repo.CreateOrGet(ctx, diffType); !errors.Is(err, task.ErrIdempotencyConflict) {
			t.Errorf("different type error = %v, want ErrIdempotencyConflict", err)
		}
	})

	t.Run("CreateOrGet_ConcurrentDuplicates", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		idemKey := uniqueID("idem-conc")
		const callers = 10
		var wg sync.WaitGroup
		start := make(chan struct{})

		type res struct {
			id      string
			created bool
			err     error
		}
		results := make([]res, callers)

		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				tk, created, err := repo.CreateOrGet(ctx, task.Task{
					ID:             uniqueID(fmt.Sprintf("idem-conc-%d", idx)),
					Type:           "email.send",
					Payload:        json.RawMessage(`{"to":"user@example.com"}`),
					IdempotencyKey: idemKey,
				})
				results[idx] = res{id: tk.ID, created: created, err: err}
			}(i)
		}

		close(start)
		wg.Wait()

		createdCount := 0
		var canonicalID string
		for i, r := range results {
			if r.err != nil {
				t.Fatalf("caller %d error = %v", i, r.err)
			}
			if r.created {
				createdCount++
			}
			if canonicalID == "" {
				canonicalID = r.id
			} else if r.id != canonicalID {
				t.Errorf("caller %d got ID %q, want %q", i, r.id, canonicalID)
			}
		}
		if createdCount != 1 {
			t.Errorf("createdCount = %d, want 1", createdCount)
		}
	})

	t.Run("ClaimNext_EmptyAndComplete", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		if _, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration); err != nil || ok {
			t.Fatalf("empty ClaimNext() = (ok=%v, err=%v), want (false, nil)", ok, err)
		}

		id := uniqueID("claim-complete")
		if err := repo.Create(ctx, task.Task{ID: id, Type: "demo", Payload: json.RawMessage(`{"k":1}`)}); err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		// Completing a pending task must fail with ErrLeaseLost.
		if err := repo.Complete(ctx, id, "worker-1", 1); !errors.Is(err, task.ErrLeaseLost) {
			t.Errorf("Complete() on pending task err = %v, want ErrLeaseLost", err)
		}

		claimed, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
		if err != nil || !ok {
			t.Fatalf("ClaimNext() = (ok=%v, err=%v), want (true, nil)", ok, err)
		}
		if claimed.ID != id || claimed.Status != task.StatusProcessing || claimed.Attempts != 1 || claimed.FencingToken != 1 {
			t.Fatalf("claimed = %+v", claimed)
		}
		if claimed.WorkerID == nil || *claimed.WorkerID != "worker-1" {
			t.Errorf("WorkerID = %v, want worker-1", claimed.WorkerID)
		}
		if claimed.LeaseExpiresAt == nil || !claimed.LeaseExpiresAt.After(time.Now().Add(-time.Second)) {
			t.Errorf("LeaseExpiresAt = %v, want future timestamp", claimed.LeaseExpiresAt)
		}

		if err := repo.Complete(ctx, id, "worker-1", claimed.FencingToken); err != nil {
			t.Fatalf("Complete() error = %v", err)
		}

		got, err := repo.GetByID(ctx, id)
		if err != nil {
			t.Fatalf("GetByID() error = %v", err)
		}
		if got.Status != task.StatusCompleted || got.WorkerID != nil || got.LeaseExpiresAt != nil || got.CompletedAt == nil {
			t.Errorf("completed task = %+v", got)
		}
	})

	t.Run("SuccessfulRetryFlow_And_DelayedRetries", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		id := uniqueID("retry-flow")
		if err := repo.Create(ctx, task.Task{ID: id, Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		claimed1, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
		if err != nil || !ok {
			t.Fatalf("ClaimNext() 1 = (ok=%v, err=%v)", ok, err)
		}

		// Schedule retry in the future -> must not be claimable until available_at arrives.
		futureAt := time.Now().Add(140 * time.Millisecond)
		if err := repo.ScheduleRetry(ctx, id, "worker-1", claimed1.FencingToken, futureAt, "temporary timeout"); err != nil {
			t.Fatalf("ScheduleRetry() error = %v", err)
		}

		inWait, err := repo.GetByID(ctx, id)
		if err != nil {
			t.Fatalf("GetByID() error = %v", err)
		}
		if inWait.Status != task.StatusRetryWait || inWait.LastError == nil || *inWait.LastError != "temporary timeout" || inWait.WorkerID != nil {
			t.Fatalf("retry_wait state = %+v", inWait)
		}

		if _, ok, err := repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration); err != nil || ok {
			t.Fatalf("ClaimNext() before available_at = (ok=%v, err=%v), want (false, nil)", ok, err)
		}

		time.Sleep(180 * time.Millisecond)

		claimed2, ok, err := repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration)
		if err != nil || !ok || claimed2.ID != id {
			t.Fatalf("ClaimNext() after available_at = (ok=%v, id=%q, err=%v)", ok, claimed2.ID, err)
		}
		if claimed2.Attempts != 2 || claimed2.FencingToken != 2 {
			t.Errorf("claimed2 attempts=%d token=%d, want 2/2", claimed2.Attempts, claimed2.FencingToken)
		}

		if err := repo.Complete(ctx, id, "worker-2", claimed2.FencingToken); err != nil {
			t.Fatalf("Complete() error = %v", err)
		}
		completed, err := repo.GetByID(ctx, id)
		if err != nil {
			t.Fatalf("GetByID() error = %v", err)
		}
		if completed.Status != task.StatusCompleted || completed.LastError != nil {
			t.Errorf("completed = %+v", completed)
		}
	})

	t.Run("ExhaustedAttempts_And_PermanentFailure", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		id := uniqueID("exhausted")
		if err := repo.Create(ctx, task.Task{ID: id, Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		for attempt := 1; attempt <= task.DefaultMaxAttempts; attempt++ {
			claimed, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration)
			if err != nil || !ok || claimed.ID != id {
				t.Fatalf("attempt %d ClaimNext() = (ok=%v, id=%q, err=%v)", attempt, ok, claimed.ID, err)
			}
			if claimed.Attempts != attempt {
				t.Fatalf("attempt %d Attempts = %d", attempt, claimed.Attempts)
			}
			if attempt < task.DefaultMaxAttempts {
				if err := repo.ScheduleRetry(ctx, id, "worker-1", claimed.FencingToken, time.Now().Add(-10*time.Millisecond), fmt.Sprintf("err-%d", attempt)); err != nil {
					t.Fatalf("ScheduleRetry() error = %v", err)
				}
			} else {
				if err := repo.Fail(ctx, id, "worker-1", claimed.FencingToken, "max attempts exhausted"); err != nil {
					t.Fatalf("Fail() error = %v", err)
				}
			}
		}

		failed, err := repo.GetByID(ctx, id)
		if err != nil {
			t.Fatalf("GetByID() error = %v", err)
		}
		if failed.Status != task.StatusFailed || failed.Attempts != task.DefaultMaxAttempts || failed.LastError == nil || *failed.LastError != "max attempts exhausted" {
			t.Errorf("failed task = %+v", failed)
		}

		if _, ok, err := repo.ClaimNext(ctx, "worker-1", task.DefaultLeaseDuration); err != nil || ok {
			t.Fatalf("ClaimNext() on failed task = (ok=%v, err=%v), want (false, nil)", ok, err)
		}
	})

	t.Run("ConcurrentWorkers", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		const numTasks = 30
		const numWorkers = 6
		ids := make([]string, numTasks)
		for i := 0; i < numTasks; i++ {
			ids[i] = uniqueID(fmt.Sprintf("conc-%02d", i))
			if err := repo.Create(ctx, task.Task{ID: ids[i], Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
				t.Fatalf("Create(%s) error = %v", ids[i], err)
			}
		}

		var claimedCount int64
		var mu sync.Mutex
		claimedBy := make(map[string]int)
		var duplicates []string

		var wg sync.WaitGroup
		for w := 1; w <= numWorkers; w++ {
			wg.Add(1)
			go func(wNum int) {
				defer wg.Done()
				wName := fmt.Sprintf("worker-%d", wNum)
				for {
					c, ok, err := repo.ClaimNext(ctx, wName, task.DefaultLeaseDuration)
					if err != nil {
						t.Errorf("worker %d ClaimNext() error = %v", wNum, err)
						return
					}
					if !ok {
						return
					}
					mu.Lock()
					if prev, exists := claimedBy[c.ID]; exists {
						duplicates = append(duplicates, fmt.Sprintf("%s by %d and %d", c.ID, prev, wNum))
					}
					claimedBy[c.ID] = wNum
					claimedCount++
					mu.Unlock()

					if err := repo.Complete(ctx, c.ID, wName, c.FencingToken); err != nil {
						t.Errorf("worker %d Complete(%s) error = %v", wNum, c.ID, err)
					}
				}
			}(w)
		}
		wg.Wait()

		if len(duplicates) > 0 {
			t.Fatalf("duplicate claims: %v", duplicates)
		}
		if int(claimedCount) != numTasks {
			t.Fatalf("claimedCount = %d, want %d", claimedCount, numTasks)
		}
		for _, id := range ids {
			got, err := repo.GetByID(ctx, id)
			if err != nil {
				t.Fatalf("GetByID(%s) error = %v", id, err)
			}
			if got.Status != task.StatusCompleted || got.Attempts != 1 {
				t.Errorf("task %s = (status=%q, attempts=%d), want (completed, 1)", id, got.Status, got.Attempts)
			}
		}
	})

	t.Run("ExpiredLease_ReclaimAndFencing", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		id := uniqueID("lease-fence")
		if err := repo.Create(ctx, task.Task{ID: id, Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		c1, ok, err := repo.ClaimNext(ctx, "worker-1", 60*time.Millisecond)
		if err != nil || !ok {
			t.Fatalf("ClaimNext() 1 = (ok=%v, err=%v)", ok, err)
		}
		if _, ok, err := repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration); err != nil || ok {
			t.Fatalf("expected no claim before expiry, got ok=%v err=%v", ok, err)
		}

		time.Sleep(100 * time.Millisecond)

		c2, ok, err := repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration)
		if err != nil || !ok || c2.ID != id {
			t.Fatalf("reclaim ClaimNext() = (ok=%v, id=%q, err=%v)", ok, c2.ID, err)
		}
		if c2.Attempts != 2 || c2.FencingToken != 2 {
			t.Errorf("reclaimed attempts=%d token=%d, want 2/2", c2.Attempts, c2.FencingToken)
		}

		// Stale worker operations must all be rejected with ErrLeaseLost.
		if err := repo.Complete(ctx, id, "worker-1", c1.FencingToken); !errors.Is(err, task.ErrLeaseLost) {
			t.Errorf("stale Complete() = %v, want ErrLeaseLost", err)
		}
		if err := repo.Fail(ctx, id, "worker-1", c1.FencingToken, "stale fail"); !errors.Is(err, task.ErrLeaseLost) {
			t.Errorf("stale Fail() = %v, want ErrLeaseLost", err)
		}
		if err := repo.ScheduleRetry(ctx, id, "worker-1", c1.FencingToken, time.Now(), "stale retry"); !errors.Is(err, task.ErrLeaseLost) {
			t.Errorf("stale ScheduleRetry() = %v, want ErrLeaseLost", err)
		}
		if err := repo.RenewLease(ctx, id, "worker-1", c1.FencingToken, task.DefaultLeaseDuration); !errors.Is(err, task.ErrLeaseLost) {
			t.Errorf("stale RenewLease() = %v, want ErrLeaseLost", err)
		}

		if err := repo.Complete(ctx, id, "worker-2", c2.FencingToken); err != nil {
			t.Fatalf("worker-2 Complete() error = %v", err)
		}
	})

	t.Run("RenewLease_DelayedHeartbeat", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		id := uniqueID("renew-lease")
		if err := repo.Create(ctx, task.Task{ID: id, Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		claimed, ok, err := repo.ClaimNext(ctx, "worker-1", 150*time.Millisecond)
		if err != nil || !ok {
			t.Fatalf("ClaimNext() = (ok=%v, err=%v)", ok, err)
		}

		time.Sleep(80 * time.Millisecond)
		if err := repo.RenewLease(ctx, id, "worker-1", claimed.FencingToken, 150*time.Millisecond); err != nil {
			t.Fatalf("RenewLease() error = %v", err)
		}

		time.Sleep(90 * time.Millisecond)
		if _, ok, err := repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration); err != nil || ok {
			t.Fatalf("expected task to stay leased after renewal, got ok=%v err=%v", ok, err)
		}

		time.Sleep(120 * time.Millisecond)
		if err := repo.RenewLease(ctx, id, "worker-1", claimed.FencingToken, 150*time.Millisecond); !errors.Is(err, task.ErrLeaseLost) {
			t.Errorf("RenewLease() after expiry = %v, want ErrLeaseLost", err)
		}
	})

	t.Run("ExpiredLease_MaxAttemptsExhausted", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		expiredID := uniqueID("crash-exhausted")
		if err := repo.Create(ctx, task.Task{ID: expiredID, Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatalf("Create(expiredID) error = %v", err)
		}

		for attempt := 1; attempt <= task.DefaultMaxAttempts; attempt++ {
			claimed, ok, err := repo.ClaimNext(ctx, fmt.Sprintf("crashed-%d", attempt), 40*time.Millisecond)
			if err != nil || !ok || claimed.ID != expiredID {
				t.Fatalf("attempt %d ClaimNext() = (ok=%v, id=%q, err=%v)", attempt, ok, claimed.ID, err)
			}
			time.Sleep(65 * time.Millisecond)
		}

		freshID := uniqueID("crash-fresh")
		if err := repo.Create(ctx, task.Task{ID: freshID, Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatalf("Create(freshID) error = %v", err)
		}

		claimedFresh, ok, err := repo.ClaimNext(ctx, "healthy-worker", task.DefaultLeaseDuration)
		if err != nil || !ok || claimedFresh.ID != freshID {
			t.Fatalf("ClaimNext() fresh = (ok=%v, id=%q, err=%v), want %q", ok, claimedFresh.ID, err, freshID)
		}

		exhausted, err := repo.GetByID(ctx, expiredID)
		if err != nil {
			t.Fatalf("GetByID(expiredID) error = %v", err)
		}
		if exhausted.Status != task.StatusFailed || exhausted.Attempts != task.DefaultMaxAttempts || exhausted.WorkerID != nil || exhausted.LeaseExpiresAt != nil {
			t.Errorf("exhausted = %+v", exhausted)
		}
	})

	t.Run("ConcurrentRecovery", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		const numTasks = 15
		const numWorkers = 6
		ids := make([]string, numTasks)
		for i := 0; i < numTasks; i++ {
			ids[i] = uniqueID(fmt.Sprintf("conc-rec-%02d", i))
			if err := repo.Create(ctx, task.Task{ID: ids[i], Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
				t.Fatalf("Create(%s) error = %v", ids[i], err)
			}
		}

		for i := 0; i < numTasks; i++ {
			if _, ok, err := repo.ClaimNext(ctx, "crashed-worker", 200*time.Millisecond); err != nil || !ok {
				t.Fatalf("initial claim %d failed: ok=%v err=%v", i, ok, err)
			}
		}
		time.Sleep(250 * time.Millisecond)

		var recovered int64
		var mu sync.Mutex
		by := make(map[string]string)
		var dups []string

		var wg sync.WaitGroup
		for w := 1; w <= numWorkers; w++ {
			wg.Add(1)
			go func(wNum int) {
				defer wg.Done()
				wName := fmt.Sprintf("rec-worker-%d", wNum)
				for {
					c, ok, err := repo.ClaimNext(ctx, wName, task.DefaultLeaseDuration)
					if err != nil {
						t.Errorf("%s ClaimNext() error = %v", wName, err)
						return
					}
					if !ok {
						return
					}
					mu.Lock()
					if prev, exists := by[c.ID]; exists {
						dups = append(dups, fmt.Sprintf("%s by %s and %s", c.ID, prev, wName))
					}
					by[c.ID] = wName
					recovered++
					mu.Unlock()

					if err := repo.Complete(ctx, c.ID, wName, c.FencingToken); err != nil {
						t.Errorf("%s Complete(%s) error = %v", wName, c.ID, err)
					}
				}
			}(w)
		}
		wg.Wait()

		if len(dups) > 0 {
			t.Fatalf("duplicate recoveries: %v", dups)
		}
		if int(recovered) != numTasks {
			t.Fatalf("recovered = %d, want %d", recovered, numTasks)
		}
	})

	t.Run("ConcurrentCompletionAndLeaseExpiration", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		id := uniqueID("race-complete-expire")
		if err := repo.Create(ctx, task.Task{ID: id, Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		c1, ok, err := repo.ClaimNext(ctx, "worker-1", 40*time.Millisecond)
		if err != nil || !ok {
			t.Fatalf("ClaimNext() = (ok=%v, err=%v)", ok, err)
		}

		time.Sleep(45 * time.Millisecond)

		var complete1Err error
		var c2 task.Task
		var ok2 bool
		var claim2Err error

		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			complete1Err = repo.Complete(ctx, id, "worker-1", c1.FencingToken)
		}()
		go func() {
			defer wg.Done()
			<-start
			c2, ok2, claim2Err = repo.ClaimNext(ctx, "worker-2", task.DefaultLeaseDuration)
		}()
		close(start)
		wg.Wait()

		if claim2Err != nil {
			t.Fatalf("worker-2 ClaimNext() error = %v", claim2Err)
		}

		if ok2 {
			// Worker 2 reclaimed the task; worker 1's completion must either have been rejected with ErrLeaseLost,
			// OR succeeded before worker 2 claimed (impossible if ok2=true because ClaimNext requires status='processing').
			if !errors.Is(complete1Err, task.ErrLeaseLost) {
				t.Errorf("expected worker-1 Complete() to fail with ErrLeaseLost when worker-2 reclaimed, got %v", complete1Err)
			}
			if err := repo.Complete(ctx, id, "worker-2", c2.FencingToken); err != nil {
				t.Fatalf("worker-2 Complete() error = %v", err)
			}
		} else if complete1Err != nil {
			t.Errorf("worker-2 did not reclaim, yet worker-1 Complete() failed: %v", complete1Err)
		}

		got, err := repo.GetByID(ctx, id)
		if err != nil {
			t.Fatalf("GetByID() error = %v", err)
		}
		if got.Status != task.StatusCompleted {
			t.Errorf("final Status = %q, want completed", got.Status)
		}
	})

	t.Run("DLQ_ListGetAndManualRetry", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		id1 := uniqueID("dlq-1")
		id2 := uniqueID("dlq-2")
		pendingID := uniqueID("dlq-pending")

		for _, id := range []string{id1, id2, pendingID} {
			if err := repo.Create(ctx, task.Task{ID: id, Type: "email.send", Payload: json.RawMessage(`{"to":"a@b.com"}`), IdempotencyKey: id}); err != nil {
				t.Fatalf("Create(%s) error = %v", id, err)
			}
		}

		for _, id := range []string{id1, id2} {
			c, ok, err := repo.ClaimNext(ctx, "worker-dlq", task.DefaultLeaseDuration)
			if err != nil || !ok {
				t.Fatalf("ClaimNext() error = %v ok = %v", err, ok)
			}
			if err := repo.Fail(ctx, c.ID, "worker-dlq", c.FencingToken, "fatal "+c.ID); err != nil {
				t.Fatalf("Fail(%s) error = %v", id, err)
			}
			time.Sleep(5 * time.Millisecond)
		}

		// Non-failed task must return ErrTaskNotFound on GetFailedByID and ErrTaskNotFailed on RetryFailed.
		if _, err := repo.GetFailedByID(ctx, pendingID); !errors.Is(err, task.ErrTaskNotFound) {
			t.Errorf("GetFailedByID(pending) = %v, want ErrTaskNotFound", err)
		}
		if _, err := repo.RetryFailed(ctx, pendingID); !errors.Is(err, task.ErrTaskNotFailed) {
			t.Errorf("RetryFailed(pending) = %v, want ErrTaskNotFailed", err)
		}
		if _, err := repo.RetryFailed(ctx, uniqueID("missing-dlq")); !errors.Is(err, task.ErrTaskNotFound) {
			t.Errorf("RetryFailed(missing) = %v, want ErrTaskNotFound", err)
		}

		// Failed task retrieval.
		got1, err := repo.GetFailedByID(ctx, id1)
		if err != nil || got1.Status != task.StatusFailed {
			t.Fatalf("GetFailedByID(%s) = (%+v, %v)", id1, got1, err)
		}

		listed, err := repo.ListFailed(ctx, 10, 0)
		if err != nil {
			t.Fatalf("ListFailed() error = %v", err)
		}
		if len(listed) < 2 || listed[0].ID != id2 || listed[1].ID != id1 {
			t.Errorf("ListFailed() order = %+v, want [%s, %s, ...]", listed, id2, id1)
		}

		// Concurrent RetryFailed: only 1 caller succeeds, others get ErrTaskNotFailed.
		const callers = 8
		var wg sync.WaitGroup
		start := make(chan struct{})
		var okCount, conflictCount atomic.Int32
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				retried, err := repo.RetryFailed(ctx, id1)
				if err == nil {
					okCount.Add(1)
					if retried.Status != task.StatusPending || retried.Attempts != 0 || retried.LastError == nil || retried.LastAttemptAt == nil {
						t.Errorf("retried task metadata mismatch: %+v", retried)
					}
				} else if errors.Is(err, task.ErrTaskNotFailed) {
					conflictCount.Add(1)
				} else {
					t.Errorf("unexpected RetryFailed() error = %v", err)
				}
			}()
		}
		close(start)
		wg.Wait()

		if okCount.Load() != 1 || conflictCount.Load() != callers-1 {
			t.Errorf("concurrent RetryFailed ok=%d conflict=%d, want 1/%d", okCount.Load(), conflictCount.Load(), callers-1)
		}

		// Requeued task is no longer in DLQ.
		if _, err := repo.GetFailedByID(ctx, id1); !errors.Is(err, task.ErrTaskNotFound) {
			t.Errorf("GetFailedByID(%s) after retry = %v, want ErrTaskNotFound", id1, err)
		}
	})

	t.Run("RecordEmailDelivery_Idempotency", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		taskID := uniqueID("email-task")
		if err := repo.Create(ctx, task.Task{ID: taskID, Type: "email.send", Payload: json.RawMessage(`{"to":"a@b.com"}`)}); err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		key := uniqueID("email-op")
		inserted1, err := repo.RecordEmailDelivery(ctx, taskID, key, json.RawMessage(`{"to":"a@b.com"}`))
		if err != nil || !inserted1 {
			t.Fatalf("first RecordEmailDelivery() = (%v, %v), want (true, nil)", inserted1, err)
		}

		inserted2, err := repo.RecordEmailDelivery(ctx, taskID, key, json.RawMessage(`{"to":"a@b.com"}`))
		if err != nil || inserted2 {
			t.Fatalf("duplicate RecordEmailDelivery() = (%v, %v), want (false, nil)", inserted2, err)
		}
	})

	t.Run("GetQueueStats", func(t *testing.T) {
		repo, cleanup := newRepo(t)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		empty, err := repo.GetQueueStats(ctx)
		if err != nil {
			t.Fatalf("GetQueueStats() empty error = %v", err)
		}
		if empty.Pending != 0 || empty.Processing != 0 || empty.RetryWait != 0 || empty.OldestPendingAgeSeconds != 0 {
			t.Fatalf("empty stats = %+v, want zeros", empty)
		}

		// Create: 1 old eligible pending, 1 new eligible pending, 1 future pending, 1 processing, 1 retry_wait, 1 completed.
		if err := repo.Create(ctx, task.Task{
			ID:          uniqueID("stats-proc"),
			Type:        "demo",
			Payload:     json.RawMessage(`{}`),
			AvailableAt: time.Now().Add(-5 * time.Second),
		}); err != nil {
			t.Fatalf("Create proc error = %v", err)
		}
		procClaimed, ok, err := repo.ClaimNext(ctx, "w-stats", task.DefaultLeaseDuration)
		if err != nil || !ok {
			t.Fatalf("ClaimNext proc = (%v, %v)", ok, err)
		}
		_ = procClaimed

		if err := repo.Create(ctx, task.Task{
			ID:          uniqueID("stats-retry"),
			Type:        "demo",
			Payload:     json.RawMessage(`{}`),
			AvailableAt: time.Now().Add(-4 * time.Second),
		}); err != nil {
			t.Fatalf("Create retry error = %v", err)
		}
		retryClaimed, ok, err := repo.ClaimNext(ctx, "w-stats", task.DefaultLeaseDuration)
		if err != nil || !ok {
			t.Fatalf("ClaimNext retry = (%v, %v)", ok, err)
		}
		if err := repo.ScheduleRetry(ctx, retryClaimed.ID, "w-stats", retryClaimed.FencingToken, time.Now().Add(30*time.Second), "wait"); err != nil {
			t.Fatalf("ScheduleRetry error = %v", err)
		}

		if err := repo.Create(ctx, task.Task{
			ID:          uniqueID("stats-done"),
			Type:        "demo",
			Payload:     json.RawMessage(`{}`),
			AvailableAt: time.Now().Add(-3 * time.Second),
		}); err != nil {
			t.Fatalf("Create done error = %v", err)
		}
		doneClaimed, ok, err := repo.ClaimNext(ctx, "w-stats", task.DefaultLeaseDuration)
		if err != nil || !ok {
			t.Fatalf("ClaimNext done = (%v, %v)", ok, err)
		}
		if err := repo.Complete(ctx, doneClaimed.ID, "w-stats", doneClaimed.FencingToken); err != nil {
			t.Fatalf("Complete error = %v", err)
		}

		// Eligible pending tasks (created at least ~80ms ago).
		if err := repo.Create(ctx, task.Task{ID: uniqueID("stats-pend-1"), Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatalf("Create pend-1 error = %v", err)
		}
		time.Sleep(80 * time.Millisecond)
		if err := repo.Create(ctx, task.Task{ID: uniqueID("stats-pend-2"), Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatalf("Create pend-2 error = %v", err)
		}
		// Future pending task must NOT be counted as eligible pending.
		if err := repo.Create(ctx, task.Task{
			ID:          uniqueID("stats-pend-future"),
			Type:        "demo",
			Payload:     json.RawMessage(`{}`),
			AvailableAt: time.Now().Add(60 * time.Second),
		}); err != nil {
			t.Fatalf("Create pend-future error = %v", err)
		}

		stats, err := repo.GetQueueStats(ctx)
		if err != nil {
			t.Fatalf("GetQueueStats() error = %v", err)
		}
		if stats.Pending != 2 {
			t.Errorf("Pending = %d, want 2", stats.Pending)
		}
		if stats.Processing != 1 {
			t.Errorf("Processing = %d, want 1", stats.Processing)
		}
		if stats.RetryWait != 1 {
			t.Errorf("RetryWait = %d, want 1", stats.RetryWait)
		}
		if stats.OldestPendingAgeSeconds < 0.05 {
			t.Errorf("OldestPendingAgeSeconds = %v, want >= 0.05", stats.OldestPendingAgeSeconds)
		}
	})
}

// RunObservabilitySuite verifies repository-level recovery/exhaustion metrics and structured logs.
func RunObservabilitySuite(t *testing.T, newObsRepo ObservabilityFactory) {
	t.Helper()

	t.Run("ClaimNext_MetricsAndStructuredLogs", func(t *testing.T) {
		var buf bytes.Buffer
		m := &mockObsMetrics{}
		repo, cleanup := newObsRepo(t, m, &buf)
		if cleanup != nil {
			defer cleanup()
		}
		ctx := context.Background()

		id := uniqueID("obs-lease")
		if err := repo.Create(ctx, task.Task{ID: id, Type: "demo", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		// Fresh claim emits no logs and no recoveries.
		claimed, ok, err := repo.ClaimNext(ctx, "worker-obs-1", 40*time.Millisecond)
		if err != nil || !ok || claimed.ID != id {
			t.Fatalf("ClaimNext() fresh = (ok=%v, err=%v)", ok, err)
		}
		if buf.Len() != 0 || m.recoveries != 0 {
			t.Fatalf("expected no log/recovery on fresh claim, got recoveries=%d log=%q", m.recoveries, buf.String())
		}

		// Let lease expire, then reclaim.
		time.Sleep(70 * time.Millisecond)
		reclaimed, ok, err := repo.ClaimNext(ctx, "worker-obs-2", 40*time.Millisecond)
		if err != nil || !ok || reclaimed.ID != id {
			t.Fatalf("ClaimNext() reclaim = (ok=%v, err=%v)", ok, err)
		}
		if m.recoveries != 1 {
			t.Errorf("recoveries = %d, want 1", m.recoveries)
		}

		var recEntry map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &recEntry); err != nil {
			t.Fatalf("unmarshal Lease recovered log: %v\nraw: %s", err, buf.String())
		}
		if recEntry["level"] != "WARN" || recEntry["msg"] != "Lease recovered" {
			t.Errorf("recEntry = %+v, want WARN Lease recovered", recEntry)
		}
		if recEntry[logging.FieldTaskID] != id || recEntry[logging.FieldWorkerID] != "worker-obs-2" {
			t.Errorf("unexpected Lease recovered fields: %+v", recEntry)
		}

		// Exhaust remaining attempts via lease expirations, then verify permanent failure metric & log.
		for attempt := 3; attempt <= task.DefaultMaxAttempts; attempt++ {
			time.Sleep(65 * time.Millisecond)
			if _, ok, err := repo.ClaimNext(ctx, fmt.Sprintf("worker-obs-%d", attempt), 40*time.Millisecond); err != nil || !ok {
				t.Fatalf("attempt %d ClaimNext() = (ok=%v, err=%v)", attempt, ok, err)
			}
		}

		buf.Reset()
		time.Sleep(65 * time.Millisecond)
		if _, ok, err := repo.ClaimNext(ctx, "worker-obs-final", task.DefaultLeaseDuration); err != nil || ok {
			t.Fatalf("ClaimNext() exhausted = (ok=%v, err=%v), want (false, nil)", ok, err)
		}

		if len(m.failed) != 1 || m.failed[0] != "demo" {
			t.Errorf("failed metrics = %v, want ['demo']", m.failed)
		}
		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 1 || lines[0] == "" {
			t.Fatalf("expected 1 error log line, got %q", buf.String())
		}
		var failEntry map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &failEntry); err != nil {
			t.Fatalf("unmarshal fail log: %v", err)
		}
		if failEntry["level"] != "ERROR" || failEntry["msg"] != "Task permanently failed" {
			t.Errorf("failEntry = %+v, want ERROR Task permanently failed", failEntry)
		}
		if failEntry[logging.FieldTaskID] != id || failEntry[logging.FieldError] != "max attempts exhausted: lease expired" {
			t.Errorf("unexpected Task permanently failed fields: %+v", failEntry)
		}
	})
}

type mockObsMetrics struct {
	mu         sync.Mutex
	failed     []string
	recoveries int
}

func (m *mockObsMetrics) TaskFailed(taskType string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed = append(m.failed, taskType)
}

func (m *mockObsMetrics) WorkerLeaseRecovered() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recoveries++
}

var idSeq atomic.Int64

func uniqueID(prefix string) string {
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), idSeq.Add(1))
}
