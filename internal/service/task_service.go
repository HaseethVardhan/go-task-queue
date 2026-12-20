package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

var (
	ErrInvalidTaskID   = errors.New("task ID cannot be empty")
	ErrInvalidTaskType = errors.New("task type cannot be empty")
)

type Metrics interface {
	TaskSubmitted(taskType string)
}

type TaskRepository interface {
	CreateOrGet(ctx context.Context, t task.Task) (task.Task, bool, error)
}

type WorkNotifier interface {
	Notify()
}

type TaskService struct {
	repo     TaskRepository
	metrics  Metrics
	logger   *slog.Logger
	notifier WorkNotifier
}

func NewTaskService(repo TaskRepository) *TaskService {
	if repo == nil {
		panic("task repository cannot be nil")
	}

	return &TaskService{
		repo: repo,
	}
}

func (s *TaskService) WithMetrics(m Metrics) *TaskService {
	s.metrics = m
	return s
}

func (s *TaskService) WithLogger(l *slog.Logger) *TaskService {
	s.logger = l
	return s
}

// WithNotifier registers a WorkNotifier invoked whenever a new task is created.
func (s *TaskService) WithNotifier(n WorkNotifier) *TaskService {
	s.notifier = n
	return s
}

func (s *TaskService) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

func (s *TaskService) Submit(ctx context.Context, t task.Task) (task.Task, bool, error) {
	if t.ID == "" {
		return task.Task{}, false, ErrInvalidTaskID
	}

	if t.Type == "" {
		return task.Task{}, false, ErrInvalidTaskType
	}

	if err := ctx.Err(); err != nil {
		return task.Task{}, false, err
	}

	saved, created, err := s.repo.CreateOrGet(ctx, t)
	if err != nil {
		return task.Task{}, false, fmt.Errorf("submit task:%w", err)
	}

	if created {
		if s.notifier != nil {
			s.notifier.Notify()
		}
		if s.metrics != nil {
			s.metrics.TaskSubmitted(saved.Type)
		}
		if logger := s.log(); logger.Enabled(ctx, slog.LevelInfo) {
			logger.LogAttrs(ctx, slog.LevelInfo, "Task submitted",
				slog.String(logging.FieldTaskID, saved.ID),
				slog.String(logging.FieldTaskType, saved.Type),
			)
		}
	}

	return saved, created, nil
}
