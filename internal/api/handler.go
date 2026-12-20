package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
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
	ListFailed(ctx context.Context, limit, offset int) ([]task.Task, error)
	GetFailedByID(ctx context.Context, id string) (task.Task, error)
	RetryFailed(ctx context.Context, id string) (task.Task, error)
}

const (
	defaultMaxRequestBodyBytes int64 = 1 << 20 // 1 MiB
	defaultDLQLimit                  = 50
	defaultMaxDLQLimit               = 1000
)

type WorkNotifier interface {
	Notify()
}

type Handler struct {
	taskService         TaskSubmitter
	taskGetter          TaskGetter
	metricsHandler      http.Handler
	notifier            WorkNotifier
	backend             string
	maxRequestBodyBytes int64
	defaultDLQLimit     int
	maxDLQLimit         int
	shuttingDown        atomic.Bool
}

func NewHandler(taskService TaskSubmitter, taskGetter TaskGetter) *Handler {
	if taskService == nil {
		panic("task service cannot be nil")
	}

	if taskGetter == nil {
		panic("task getter cannot be nil")
	}

	return &Handler{
		taskService:         taskService,
		taskGetter:          taskGetter,
		maxRequestBodyBytes: defaultMaxRequestBodyBytes,
		defaultDLQLimit:     defaultDLQLimit,
		maxDLQLimit:         defaultMaxDLQLimit,
	}
}

func (h *Handler) WithMetricsHandler(metricsHandler http.Handler) *Handler {
	h.metricsHandler = metricsHandler
	return h
}

// WithNotifier registers a WorkNotifier invoked when a DLQ task is manually retried.
func (h *Handler) WithNotifier(n WorkNotifier) *Handler {
	h.notifier = n
	return h
}

// WithBackend sets the storage backend name included in GET /health responses.
func (h *Handler) WithBackend(backend string) *Handler {
	h.backend = strings.TrimSpace(backend)
	return h
}

// WithMaxRequestBodyBytes sets the maximum allowed request body size in bytes for POST /tasks.
func (h *Handler) WithMaxRequestBodyBytes(limit int64) *Handler {
	if limit > 0 {
		h.maxRequestBodyBytes = limit
	}
	return h
}

// WithDLQLimits sets the default and maximum page size limits for GET /dlq.
func (h *Handler) WithDLQLimits(defaultLimit, maxLimit int) *Handler {
	if defaultLimit > 0 {
		h.defaultDLQLimit = defaultLimit
	}
	if maxLimit > 0 {
		h.maxDLQLimit = maxLimit
	}
	if h.maxDLQLimit < h.defaultDLQLimit {
		h.maxDLQLimit = h.defaultDLQLimit
	}
	return h
}

func (h *Handler) BeginShutdown() {
	h.shuttingDown.Store(true)
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", h.health)
	if h.metricsHandler != nil {
		mux.Handle("GET /metrics", h.metricsHandler)
	}
	mux.HandleFunc("POST /tasks", h.submitTask)
	mux.HandleFunc("GET /tasks/{id}", h.getTask)
	mux.HandleFunc("GET /dlq", h.listDLQ)
	mux.HandleFunc("GET /dlq/{id}", h.getDLQTask)
	mux.HandleFunc("POST /dlq/{id}/retry", h.retryDLQTask)
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	resp := map[string]string{
		"status": "ok",
	}
	if h.backend != "" {
		resp["backend"] = h.backend
	}
	writeJSON(w, http.StatusOK, resp)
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

	maxBodyBytes := h.maxRequestBodyBytes
	if maxBodyBytes <= 0 {
		maxBodyBytes = defaultMaxRequestBodyBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "invalid JSON request body", http.StatusBadRequest)
		return
	}

	var req submitTaskRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "invalid JSON request body", http.StatusBadRequest)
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
		if errors.Is(err, task.ErrTaskNotFound) {
			http.Error(w, "task not found", http.StatusNotFound)
			return
		}

		http.Error(w, "failed to retrieve task", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, t)
}

func (h *Handler) listDLQ(w http.ResponseWriter, r *http.Request) {
	limit := h.defaultDLQLimit
	if limit <= 0 {
		limit = defaultDLQLimit
	}
	maxLimit := h.maxDLQLimit
	if maxLimit <= 0 {
		maxLimit = defaultMaxDLQLimit
	}
	if maxLimit < limit {
		maxLimit = limit
	}
	if rawLimit := strings.TrimSpace(r.URL.Query().Get("limit")); rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil || parsed < 1 || parsed > maxLimit {
			http.Error(w, "invalid limit query parameter", http.StatusBadRequest)
			return
		}
		limit = parsed
	}

	offset := 0
	if rawOffset := strings.TrimSpace(r.URL.Query().Get("offset")); rawOffset != "" {
		parsed, err := strconv.Atoi(rawOffset)
		if err != nil || parsed < 0 {
			http.Error(w, "invalid offset query parameter", http.StatusBadRequest)
			return
		}
		offset = parsed
	}

	tasks, err := h.taskGetter.ListFailed(r.Context(), limit, offset)
	if err != nil {
		http.Error(w, "failed to list DLQ tasks", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, tasks)
}

func (h *Handler) getDLQTask(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		http.Error(w, "task ID is required", http.StatusBadRequest)
		return
	}

	t, err := h.taskGetter.GetFailedByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, task.ErrTaskNotFound) {
			http.Error(w, "failed task not found", http.StatusNotFound)
			return
		}

		http.Error(w, "failed to retrieve DLQ task", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, t)
}

func (h *Handler) retryDLQTask(w http.ResponseWriter, r *http.Request) {
	if h.shuttingDown.Load() {
		http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
		return
	}

	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		http.Error(w, "task ID is required", http.StatusBadRequest)
		return
	}

	t, err := h.taskGetter.RetryFailed(r.Context(), id)
	if err != nil {
		if errors.Is(err, task.ErrTaskNotFound) {
			http.Error(w, "task not found", http.StatusNotFound)
			return
		}
		if errors.Is(err, task.ErrTaskNotFailed) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}

		http.Error(w, "failed to retry DLQ task", http.StatusInternalServerError)
		return
	}

	if h.notifier != nil {
		h.notifier.Notify()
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
