package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

var (
	ErrInvalidTaskID   = errors.New("task ID cannot be empty")
	ErrInvalidTaskType = errors.New("task type cannot be empty")
)

type TaskRepository interface {
	CreateOrGet(ctx context.Context, t task.Task) (task.Task, bool, error)
}

type TaskService struct {
	repo TaskRepository
}

func NewTaskService(repo TaskRepository) *TaskService {
	if repo == nil {
		panic("task repository cannot be nil")
	}

	return &TaskService{
		repo: repo,
	}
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

	return saved, created, nil
}
