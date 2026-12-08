package api

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/HaseethVardhan/go-task-queue/internal/service"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

type TaskSubmitter interface {
	Submit(ctx context.Context, t task.Task) (task.Task, bool, error)
}

type TaskGetter interface {
	GetByID(ctx context.Context, id string) (task.Task, error)
}

type Handler struct {
	taskService  TaskSubmitter
	taskGetter   TaskGetter
	shuttingDown atomic.Bool
}

func NewHandler(taskService TaskSubmitter, taskGetter TaskGetter) *Handler {
	if taskService == nil {
		panic("task service cannot be nil")
	}

	if taskGetter == nil {
		panic("task getter cannot be nil")
	}

	return &Handler{
		taskService: taskService,
		taskGetter:  taskGetter,
	}
}

func (h *Handler) BeginShutdown() {
	h.shuttingDown.Store(true)
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", h.health)
	mux.HandleFunc("POST /tasks", h.submitTask)
	mux.HandleFunc("GET /tasks/{id}", h.getTask)
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status": "ok",
	})
}

type submitTaskRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

type submitTaskResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

func (h *Handler) submitTask(w http.ResponseWriter, r *http.Request) {
	if h.shuttingDown.Load() {
		http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
		return
	}

	idempotencyKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idempotencyKey == "" {
		http.Error(w, "Idempotency-Key header is required", http.StatusBadRequest)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 1<<20) // 1 MiB

	var req submitTaskRequest

	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(&req); err != nil {
		http.Error(w, "invalid JSON request body", http.StatusBadRequest)
		return
	}

	// Reject requests containing multiple JSON values.
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		http.Error(w, "request body must contain a single JSON object", http.StatusBadRequest)
		return
	}

	req.Type = strings.TrimSpace(req.Type)
	if req.Type == "" {
		http.Error(w, "task type is required", http.StatusBadRequest)
		return
	}

	if len(req.Payload) == 0 {
		req.Payload = json.RawMessage(`{}`)
	}

	id, err := generateTaskID()
	if err != nil {
		http.Error(w, "failed to generate task ID", http.StatusInternalServerError)
		return
	}

	t := task.Task{
		ID:             id,
		Type:           req.Type,
		Payload:        req.Payload,
		IdempotencyKey: idempotencyKey,
	}

	saved, created, err := h.taskService.Submit(r.Context(), t)
	if err != nil {
		if errors.Is(err, service.ErrInvalidTaskID) ||
			errors.Is(err, service.ErrInvalidTaskType) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if errors.Is(err, task.ErrIdempotencyConflict) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}

		http.Error(w, "failed to submit task", http.StatusInternalServerError)
		return
	}

	statusCode := http.StatusOK
	if created {
		statusCode = http.StatusAccepted
	}

	writeJSON(w, statusCode, submitTaskResponse{
		ID:     saved.ID,
		Status: saved.Status,
	})
}

func (h *Handler) getTask(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		http.Error(w, "task ID is required", http.StatusBadRequest)
		return
	}

	t, err := h.taskGetter.GetByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "task not found", http.StatusNotFound)
			return
		}

		http.Error(w, "failed to retrieve task", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, t)
}

func generateTaskID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}

	return "task_" + hex.EncodeToString(b[:]), nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(value)
}
