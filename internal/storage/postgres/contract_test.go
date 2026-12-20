package postgres_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/storage"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/repotest"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type trackedPostgresRepo struct {
	*postgres.TaskRepository
	mu  sync.Mutex
	ids []string
}

func (r *trackedPostgresRepo) track(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ids = append(r.ids, id)
}

func (r *trackedPostgresRepo) Create(ctx context.Context, t task.Task) error {
	r.track(t.ID)
	return r.TaskRepository.Create(ctx, t)
}

func (r *trackedPostgresRepo) CreateOrGet(ctx context.Context, t task.Task) (task.Task, bool, error) {
	r.track(t.ID)
	saved, created, err := r.TaskRepository.CreateOrGet(ctx, t)
	if saved.ID != "" {
		r.track(saved.ID)
	}
	return saved, created, err
}

func (r *trackedPostgresRepo) cleanup(t *testing.T, db *sql.DB) {
	t.Helper()
	r.mu.Lock()
	ids := append([]string(nil), r.ids...)
	r.mu.Unlock()

	for _, id := range ids {
		if _, err := db.ExecContext(context.Background(), `DELETE FROM tasks WHERE id = $1`, id); err != nil {
			t.Errorf("cleanup postgres task %q: %v", id, err)
		}
	}
}

func TestPostgresContract(t *testing.T) {
	db := openTestDB(t)

	repotest.RunSuite(t, func(t *testing.T) (storage.TaskRepository, func()) {
		repo := &trackedPostgresRepo{
			TaskRepository: postgres.NewTaskRepository(db),
		}
		return repo, func() {
			repo.cleanup(t, db)
		}
	})

	repotest.RunObservabilitySuite(t, func(t *testing.T, m repotest.RepoMetrics, logBuf *bytes.Buffer) (storage.TaskRepository, func()) {
		repo := &trackedPostgresRepo{
			TaskRepository: postgres.NewTaskRepository(db).
				WithMetrics(m).
				WithLogger(logging.New(logBuf)),
		}
		return repo, func() {
			repo.cleanup(t, db)
		}
	})
}

// Verify trackedPostgresRepo satisfies storage.TaskRepository.
var _ storage.TaskRepository = (*trackedPostgresRepo)(nil)

// Ensure unused json/time imports don't creep in if refactored.
var _ = json.RawMessage{}
var _ = time.Second
