package e2e_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/api"
	"github.com/HaseethVardhan/go-task-queue/internal/service"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
	"github.com/HaseethVardhan/go-task-queue/internal/worker"
)

const testDBAdvisoryLockID int64 = 742819305

func TestMain(m *testing.M) {
	flag.Parse()
	if !testing.Short() {
		if connString := os.Getenv("DATABASE_URL"); connString != "" {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			db, err := postgres.Open(ctx, connString)
			if err != nil {
				cancel()
				fmt.Fprintf(os.Stderr, "connect test lock db: %v\n", err)
				os.Exit(1)
			}
			lockConn, err := db.Conn(ctx)
			if err != nil {
				cancel()
				_ = db.Close()
				fmt.Fprintf(os.Stderr, "acquire test lock conn: %v\n", err)
				os.Exit(1)
			}
			if _, err := lockConn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, testDBAdvisoryLockID); err != nil {
				cancel()
				_ = lockConn.Close()
				_ = db.Close()
				fmt.Fprintf(os.Stderr, "acquire test db advisory lock: %v\n", err)
				os.Exit(1)
			}
			cancel()

			code := m.Run()

			unlockCtx, unlockCancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = lockConn.ExecContext(unlockCtx, `SELECT pg_advisory_unlock($1)`, testDBAdvisoryLockID)
			unlockCancel()
			_ = lockConn.Close()
			_ = db.Close()
			os.Exit(code)
		}
	}
	os.Exit(m.Run())
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping e2e test in short mode")
	}

	connString := os.Getenv("DATABASE_URL")
	if connString == "" {
		t.Fatal("DATABASE_URL environment variable is required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	db, err := postgres.Open(ctx, connString)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})

	return db
}

func insertTestTask(t *testing.T, db *sql.DB, id string, status string) {
	t.Helper()

	_, err := db.ExecContext(
		context.Background(),
		`INSERT INTO tasks (id, type, payload, status)
		 VALUES ($1, $2, $3, $4)`,
		id,
		"demo",
		[]byte(`{"message":"test"}`),
		status,
	)
	if err != nil {
		t.Fatalf("insert test task: %v", err)
	}

	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, id); err != nil {
			t.Errorf("clean up test task %q: %v", id, err)
		}
	})
}

func insertEmailTask(t *testing.T, db *sql.DB, id string, payload json.RawMessage) {
	t.Helper()

	_, err := db.ExecContext(
		context.Background(),
		`INSERT INTO tasks (id, type, payload, status) VALUES ($1, $2, $3, $4)`,
		id,
		"email.send",
		string(payload),
		task.StatusPending,
	)
	if err != nil {
		t.Fatalf("insert email task %q: %v", id, err)
	}

	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, id); err != nil {
			t.Errorf("clean up email task %q: %v", id, err)
		}
	})
}

func countEmailDeliveriesByKey(t *testing.T, db *sql.DB, key string) int {
	t.Helper()

	var count int
	if err := db.QueryRowContext(
		context.Background(),
		`SELECT COUNT(*) FROM email_deliveries WHERE idempotency_key = $1`,
		key,
	).Scan(&count); err != nil {
		t.Fatalf("count email_deliveries for key %q: %v", key, err)
	}
	return count
}

func newTestAPIMux(repo *postgres.TaskRepository) *http.ServeMux {
	mux := http.NewServeMux()
	h := api.NewHandler(service.NewTaskService(repo), repo)
	h.RegisterRoutes(mux)
	return mux
}

func submitTaskViaAPI(t *testing.T, mux *http.ServeMux, idempotencyKey, taskType string, payload json.RawMessage) (int, string) {
	t.Helper()

	body, err := json.Marshal(map[string]any{
		"type":    taskType,
		"payload": payload,
	})
	if err != nil {
		t.Fatalf("marshal submit body: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewReader(body))
	req.Header.Set("Idempotency-Key", idempotencyKey)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	var resp struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	if rec.Code == http.StatusAccepted || rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode submit response: %v", err)
		}
	}
	return rec.Code, resp.ID
}

func waitForTaskStatus(t *testing.T, repo *postgres.TaskRepository, taskID string, wantStatus task.Status, timeout time.Duration) task.Task {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		got, err := repo.GetByID(context.Background(), taskID)
		if err == nil && got.Status == wantStatus {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %q did not reach status %q within %v (last=%+v, err=%v)", taskID, wantStatus, timeout, got, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func runWorkerUntilStopped(ctx context.Context, w *worker.Worker) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Start(ctx)
	}()
	return done
}
