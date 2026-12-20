package redis

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/storage"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

const (
	defaultKeyPrefix = "gotask:"
	defaultDLQLimit  = 50

	opCreateOrGet = "create_or_get"
	opClaimNext   = "claim_next"
	opComplete    = "complete"
	opRenewLease  = "renew_lease"

	phaseQueryExec = "query_exec"
	phaseTotal     = "total"
)

// Metrics captures repository-level failure, recovery, and operation latency metrics.
type Metrics interface {
	TaskFailed(taskType string)
	WorkerLeaseRecovered()
}

type dbOperationMetrics interface {
	ObserveDBOperationDuration(operation string, duration time.Duration)
}

type dbOperationPhaseMetrics interface {
	ObserveDBOperationPhaseDuration(operation, phase string, duration time.Duration)
}

// TaskRepository implements storage.TaskRepository backed by Redis.
type TaskRepository struct {
	client          *goredis.Client
	keyPrefix       string
	metrics         Metrics
	logger          *slog.Logger
	defaultDLQLimit int
	maxAttempts     int
}

var _ storage.TaskRepository = (*TaskRepository)(nil)

// NewTaskRepository constructs a Redis-backed TaskRepository using the provided go-redis client.
func NewTaskRepository(client *goredis.Client) *TaskRepository {
	if client == nil {
		panic("redis client cannot be nil")
	}
	return &TaskRepository{
		client:          client,
		keyPrefix:       defaultKeyPrefix,
		defaultDLQLimit: defaultDLQLimit,
		maxAttempts:     task.DefaultMaxAttempts,
	}
}

// WithKeyPrefix sets a custom key prefix (useful for isolating parallel test runs).
func (r *TaskRepository) WithKeyPrefix(prefix string) *TaskRepository {
	trimmed := strings.TrimSpace(prefix)
	if trimmed != "" {
		if !strings.HasSuffix(trimmed, ":") {
			trimmed += ":"
		}
		r.keyPrefix = trimmed
	}
	return r
}

func (r *TaskRepository) WithMetrics(m Metrics) *TaskRepository {
	r.metrics = m
	return r
}

func (r *TaskRepository) WithLogger(l *slog.Logger) *TaskRepository {
	r.logger = l
	return r
}

// WithDefaultDLQLimit sets the fallback page limit used by ListFailed when limit <= 0.
func (r *TaskRepository) WithDefaultDLQLimit(limit int) *TaskRepository {
	if limit > 0 {
		r.defaultDLQLimit = limit
	}
	return r
}

// WithMaxAttempts sets the maximum attempts threshold used when reclaiming expired leases.
func (r *TaskRepository) WithMaxAttempts(maxAttempts int) *TaskRepository {
	if maxAttempts > 0 {
		r.maxAttempts = maxAttempts
	}
	return r
}

func (r *TaskRepository) effectiveDefaultDLQLimit() int {
	if r.defaultDLQLimit > 0 {
		return r.defaultDLQLimit
	}
	return defaultDLQLimit
}

func (r *TaskRepository) effectiveMaxAttempts() int {
	if r.maxAttempts > 0 {
		return r.maxAttempts
	}
	return task.DefaultMaxAttempts
}

func (r *TaskRepository) log() *slog.Logger {
	if r.logger != nil {
		return r.logger
	}
	return slog.Default()
}

func (r *TaskRepository) observeOpPhase(operation, phase string, d time.Duration) {
	if obs, ok := r.metrics.(dbOperationPhaseMetrics); ok {
		obs.ObserveDBOperationPhaseDuration(operation, phase, d)
		return
	}
	if phase == phaseTotal {
		if obs, ok := r.metrics.(dbOperationMetrics); ok {
			obs.ObserveDBOperationDuration(operation, d)
		}
	}
}

func (r *TaskRepository) taskKey(id string) string {
	return r.keyPrefix + "task:" + id
}

func (r *TaskRepository) pendingKey() string {
	return r.keyPrefix + "pending"
}

func (r *TaskRepository) pendingCustomKey() string {
	return r.keyPrefix + "pending_custom"
}

func (r *TaskRepository) retryWaitKey() string {
	return r.keyPrefix + "retry_wait"
}

func (r *TaskRepository) processingKey() string {
	return r.keyPrefix + "processing"
}

func (r *TaskRepository) dlqKey() string {
	return r.keyPrefix + "dlq"
}

func (r *TaskRepository) idemKey(key string) string {
	return r.keyPrefix + "idem:" + key
}

func (r *TaskRepository) emailDeliveryKey(key string) string {
	return r.keyPrefix + "email_delivery:" + key
}

func (r *TaskRepository) Create(ctx context.Context, t task.Task) error {
	_, _, err := r.createInternal(ctx, t, true)
	if err != nil {
		return fmt.Errorf("create task: %w", err)
	}
	return nil
}

func (r *TaskRepository) CreateOrGet(ctx context.Context, t task.Task) (task.Task, bool, error) {
	opStart := time.Now()
	saved, created, err := r.createInternal(ctx, t, false)
	r.observeOpPhase(opCreateOrGet, phaseTotal, time.Since(opStart))
	if err != nil {
		if errors.Is(err, task.ErrIdempotencyConflict) {
			return task.Task{}, false, err
		}
		return task.Task{}, false, fmt.Errorf("create task: %w", err)
	}
	return saved, created, nil
}

func (r *TaskRepository) createInternal(ctx context.Context, t task.Task, strict bool) (task.Task, bool, error) {
	if err := ctx.Err(); err != nil {
		return task.Task{}, false, err
	}
	if t.ID == "" {
		return task.Task{}, false, errors.New("task ID cannot be empty")
	}

	payload := t.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}

	var idemHash string
	if t.IdempotencyKey != "" {
		idemHash = computeIdempotencyHash(t.Type, payload)
	}

	availUs := int64(0)
	if !t.AvailableAt.IsZero() {
		availUs = t.AvailableAt.UnixMicro()
		if availUs <= 0 {
			availUs = 1
		}
	}

	strictFlag := "0"
	if strict {
		strictFlag = "1"
	}

	keys := []string{
		r.taskKey(t.ID),
		r.pendingKey(),
		r.pendingCustomKey(),
		r.idemKey(t.IdempotencyKey),
	}

	queryStart := time.Now()
	raw, err := createTaskScript.Run(
		ctx,
		r.client,
		keys,
		t.ID,
		t.Type,
		string(payload),
		strconv.FormatInt(availUs, 10),
		t.IdempotencyKey,
		idemHash,
		r.keyPrefix,
		strictFlag,
	).Result()
	if !strict {
		r.observeOpPhase(opCreateOrGet, phaseQueryExec, time.Since(queryStart))
	}
	if err != nil {
		return task.Task{}, false, err
	}

	items, ok := raw.([]any)
	if !ok || len(items) == 0 {
		return task.Task{}, false, fmt.Errorf("unexpected create script result: %T", raw)
	}

	if code, isStr := items[0].(string); isStr {
		switch code {
		case "ERR_IDEMPOTENCY_CONFLICT":
			return task.Task{}, false, task.ErrIdempotencyConflict
		case "ERR_TASK_EXISTS":
			return task.Task{}, false, fmt.Errorf("duplicate task ID %q", t.ID)
		case "ERR_IDEM_EXISTS":
			return task.Task{}, false, fmt.Errorf("duplicate idempotency key %q", t.IdempotencyKey)
		default:
			return task.Task{}, false, fmt.Errorf("unexpected script status %q", code)
		}
	}

	createdInt, ok := toInt64(items[0])
	if !ok {
		return task.Task{}, false, fmt.Errorf("unexpected created flag %T", items[0])
	}

	if createdInt == 1 {
		if len(items) < 3 {
			return task.Task{}, false, fmt.Errorf("unexpected create script result length: %d", len(items))
		}
		availParsed, ok1 := toInt64(items[1])
		createdParsed, ok2 := toInt64(items[2])
		if !ok1 || !ok2 {
			return task.Task{}, false, fmt.Errorf("unexpected create timestamps: %v", items[1:3])
		}
		createdAt := time.UnixMicro(createdParsed).UTC()
		return task.Task{
			ID:             t.ID,
			Type:           t.Type,
			Payload:        payload,
			IdempotencyKey: t.IdempotencyKey,
			Status:         task.StatusPending,
			Attempts:       0,
			AvailableAt:    time.UnixMicro(availParsed).UTC(),
			FencingToken:   0,
			CreatedAt:      &createdAt,
		}, true, nil
	}

	saved, err := parseTaskFromFlatFields(items[1:])
	if err != nil {
		return task.Task{}, false, err
	}

	return saved, false, nil
}

func (r *TaskRepository) GetByID(ctx context.Context, id string) (task.Task, error) {
	fields, err := r.client.HGetAll(ctx, r.taskKey(id)).Result()
	if err != nil {
		return task.Task{}, fmt.Errorf("get task: %w", err)
	}
	if len(fields) == 0 {
		return task.Task{}, fmt.Errorf("task %q not found: %w", id, task.ErrTaskNotFound)
	}
	return parseTaskFromMap(fields)
}

func (r *TaskRepository) ListFailed(ctx context.Context, limit, offset int) ([]task.Task, error) {
	if limit <= 0 {
		limit = r.effectiveDefaultDLQLimit()
	}
	if offset < 0 {
		offset = 0
	}

	ids, err := r.client.ZRevRange(ctx, r.dlqKey(), int64(offset), int64(offset+limit-1)).Result()
	if err != nil {
		return nil, fmt.Errorf("list failed tasks: %w", err)
	}
	if len(ids) == 0 {
		return []task.Task{}, nil
	}

	pipe := r.client.Pipeline()
	cmds := make([]*goredis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HGetAll(ctx, r.taskKey(id))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, goredis.Nil) {
		return nil, fmt.Errorf("fetch failed tasks: %w", err)
	}

	tasks := make([]task.Task, 0, len(ids))
	for _, cmd := range cmds {
		fields, err := cmd.Result()
		if err != nil || len(fields) == 0 {
			continue
		}
		t, err := parseTaskFromMap(fields)
		if err != nil {
			return nil, fmt.Errorf("parse failed task: %w", err)
		}
		if t.Status == task.StatusFailed {
			tasks = append(tasks, t)
		}
	}

	return tasks, nil
}

func (r *TaskRepository) GetFailedByID(ctx context.Context, id string) (task.Task, error) {
	t, err := r.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, task.ErrTaskNotFound) {
			return task.Task{}, fmt.Errorf("failed task %q not found: %w", id, task.ErrTaskNotFound)
		}
		return task.Task{}, fmt.Errorf("get failed task: %w", err)
	}
	if t.Status != task.StatusFailed {
		return task.Task{}, fmt.Errorf("failed task %q not found: %w", id, task.ErrTaskNotFound)
	}
	return t, nil
}

func (r *TaskRepository) RetryFailed(ctx context.Context, id string) (task.Task, error) {
	keys := []string{
		r.taskKey(id),
		r.dlqKey(),
		r.pendingKey(),
		r.pendingCustomKey(),
	}
	raw, err := retryFailedScript.Run(ctx, r.client, keys, id).Result()
	if err != nil {
		return task.Task{}, fmt.Errorf("retry failed task: %w", err)
	}

	items, ok := raw.([]any)
	if !ok || len(items) == 0 {
		return task.Task{}, fmt.Errorf("unexpected retry failed result: %T", raw)
	}

	code, ok := toInt64(items[0])
	if !ok {
		return task.Task{}, fmt.Errorf("unexpected retry failed status: %T", items[0])
	}

	switch code {
	case -1:
		return task.Task{}, fmt.Errorf("task %q not found: %w", id, task.ErrTaskNotFound)
	case 0:
		status, _ := items[1].(string)
		return task.Task{}, fmt.Errorf("retry failed task %q (status=%s): %w", id, status, task.ErrTaskNotFailed)
	case 1:
		return parseTaskFromFlatFields(items[1:])
	default:
		return task.Task{}, fmt.Errorf("unexpected retry failed code %d", code)
	}
}

func (r *TaskRepository) ClaimNext(ctx context.Context, workerID string, leaseDuration time.Duration) (task.Task, bool, error) {
	if workerID == "" {
		return task.Task{}, false, errors.New("claim task: worker ID cannot be empty")
	}
	if leaseDuration <= 0 {
		leaseDuration = task.DefaultLeaseDuration
	}

	opStart := time.Now()
	leaseUs := leaseDuration.Microseconds()
	if leaseUs <= 0 {
		leaseUs = 1
	}

	keys := []string{
		r.pendingKey(),
		r.pendingCustomKey(),
		r.retryWaitKey(),
		r.processingKey(),
		r.dlqKey(),
	}

	queryStart := time.Now()
	raw, err := claimNextScript.Run(
		ctx,
		r.client,
		keys,
		workerID,
		strconv.FormatInt(leaseUs, 10),
		strconv.Itoa(r.effectiveMaxAttempts()),
		r.keyPrefix,
	).Result()
	r.observeOpPhase(opClaimNext, phaseQueryExec, time.Since(queryStart))
	if err != nil {
		r.observeOpPhase(opClaimNext, phaseTotal, time.Since(opStart))
		return task.Task{}, false, fmt.Errorf("claim task: %w", err)
	}

	items, ok := raw.([]any)
	if !ok || len(items) < 3 {
		r.observeOpPhase(opClaimNext, phaseTotal, time.Since(opStart))
		return task.Task{}, false, fmt.Errorf("unexpected claim script result: %T", raw)
	}

	if exhaustedRaw, ok := items[0].([]any); ok && len(exhaustedRaw) >= 4 {
		for i := 0; i+3 < len(exhaustedRaw); i += 4 {
			etID, _ := exhaustedRaw[i].(string)
			etType, _ := exhaustedRaw[i+1].(string)
			etAttemptsStr, _ := exhaustedRaw[i+2].(string)
			etErr, _ := exhaustedRaw[i+3].(string)
			etAttempts, _ := strconv.Atoi(etAttemptsStr)
			if etErr == "" {
				etErr = "max attempts exhausted: lease expired"
			}
			if r.metrics != nil {
				r.metrics.TaskFailed(etType)
			}
			r.log().Error("Task permanently failed",
				slog.String(logging.FieldTaskID, etID),
				slog.String(logging.FieldTaskType, etType),
				slog.Int(logging.FieldAttempt, etAttempts),
				slog.String(logging.FieldError, etErr),
			)
		}
	}

	claimedFlag, _ := toInt64(items[1])
	recoveredFlag, _ := toInt64(items[2])
	if claimedFlag != 1 {
		r.observeOpPhase(opClaimNext, phaseTotal, time.Since(opStart))
		return task.Task{}, false, nil
	}

	claimed, err := parseClaimedTaskPositional(items[3:])
	r.observeOpPhase(opClaimNext, phaseTotal, time.Since(opStart))
	if err != nil {
		return task.Task{}, false, fmt.Errorf("parse claimed task: %w", err)
	}

	if recoveredFlag == 1 {
		if r.metrics != nil {
			r.metrics.WorkerLeaseRecovered()
		}
		r.log().Warn("Lease recovered",
			slog.String(logging.FieldTaskID, claimed.ID),
			slog.String(logging.FieldTaskType, claimed.Type),
			slog.String(logging.FieldWorkerID, workerID),
			slog.Int(logging.FieldAttempt, claimed.Attempts),
		)
	}

	return claimed, true, nil
}

func (r *TaskRepository) RenewLease(ctx context.Context, id string, workerID string, fencingToken int64, leaseDuration time.Duration) error {
	if workerID == "" {
		return errors.New("renew lease: worker ID cannot be empty")
	}
	if leaseDuration <= 0 {
		leaseDuration = task.DefaultLeaseDuration
	}

	opStart := time.Now()
	leaseUs := leaseDuration.Microseconds()
	if leaseUs <= 0 {
		leaseUs = 1
	}

	queryStart := time.Now()
	res, err := renewLeaseScript.Run(
		ctx,
		r.client,
		[]string{r.taskKey(id), r.processingKey()},
		id,
		workerID,
		strconv.FormatInt(fencingToken, 10),
		strconv.FormatInt(leaseUs, 10),
	).Int64()
	r.observeOpPhase(opRenewLease, phaseQueryExec, time.Since(queryStart))
	r.observeOpPhase(opRenewLease, phaseTotal, time.Since(opStart))
	if err != nil {
		return fmt.Errorf("renew lease: %w", err)
	}
	if res == 0 {
		return fmt.Errorf("renew lease for task %q: %w", id, task.ErrLeaseLost)
	}
	return nil
}

func (r *TaskRepository) Complete(ctx context.Context, id string, workerID string, fencingToken int64) error {
	opStart := time.Now()
	queryStart := time.Now()
	res, err := completeScript.Run(
		ctx,
		r.client,
		[]string{r.taskKey(id), r.processingKey()},
		id,
		workerID,
		strconv.FormatInt(fencingToken, 10),
	).Int64()
	r.observeOpPhase(opComplete, phaseQueryExec, time.Since(queryStart))
	r.observeOpPhase(opComplete, phaseTotal, time.Since(opStart))
	if err != nil {
		return fmt.Errorf("complete task: %w", err)
	}
	if res == 0 {
		return fmt.Errorf("complete task %q: %w", id, task.ErrLeaseLost)
	}
	return nil
}

func (r *TaskRepository) Fail(ctx context.Context, id string, workerID string, fencingToken int64, lastError ...string) error {
	errMsg := ""
	if len(lastError) > 0 && lastError[0] != "" {
		errMsg = lastError[0]
	}

	res, err := failScript.Run(
		ctx,
		r.client,
		[]string{r.taskKey(id), r.processingKey(), r.dlqKey()},
		id,
		workerID,
		strconv.FormatInt(fencingToken, 10),
		errMsg,
	).Int64()
	if err != nil {
		return fmt.Errorf("fail task: %w", err)
	}
	if res == 0 {
		return fmt.Errorf("fail task %q: %w", id, task.ErrLeaseLost)
	}
	return nil
}

func (r *TaskRepository) ScheduleRetry(ctx context.Context, id string, workerID string, fencingToken int64, availableAt time.Time, lastError string) error {
	availUs := availableAt.UnixMicro()
	res, err := scheduleRetryScript.Run(
		ctx,
		r.client,
		[]string{r.taskKey(id), r.processingKey(), r.retryWaitKey()},
		id,
		workerID,
		strconv.FormatInt(fencingToken, 10),
		strconv.FormatInt(availUs, 10),
		lastError,
	).Int64()
	if err != nil {
		return fmt.Errorf("schedule retry task: %w", err)
	}
	if res == 0 {
		return fmt.Errorf("schedule retry task %q: %w", id, task.ErrLeaseLost)
	}
	return nil
}

func (r *TaskRepository) RecordEmailDelivery(ctx context.Context, taskID, idempotencyKey string, _ json.RawMessage) (bool, error) {
	if taskID == "" {
		return false, errors.New("record email delivery: task ID cannot be empty")
	}
	if idempotencyKey == "" {
		return false, errors.New("record email delivery: idempotency key cannot be empty")
	}

	ok, err := r.client.SetNX(ctx, r.emailDeliveryKey(idempotencyKey), taskID, 0).Result()
	if err != nil {
		return false, fmt.Errorf("record email delivery: %w", err)
	}
	return ok, nil
}

func (r *TaskRepository) GetQueueStats(ctx context.Context) (storage.QueueStats, error) {
	keys := []string{
		r.pendingKey(),
		r.pendingCustomKey(),
		r.processingKey(),
		r.retryWaitKey(),
	}
	raw, err := queueStatsScript.Run(ctx, r.client, keys, r.keyPrefix).Result()
	if err != nil {
		return storage.QueueStats{}, fmt.Errorf("get queue stats: %w", err)
	}

	items, ok := raw.([]any)
	if !ok || len(items) < 4 {
		return storage.QueueStats{}, fmt.Errorf("unexpected queue stats result: %T", raw)
	}

	pending, _ := toInt64(items[0])
	processing, _ := toInt64(items[1])
	retryWait, _ := toInt64(items[2])
	ageStr, _ := items[3].(string)
	ageSec, _ := strconv.ParseFloat(ageStr, 64)
	if ageSec < 0 {
		ageSec = 0
	}

	return storage.QueueStats{
		Pending:                 int(pending),
		Processing:              int(processing),
		RetryWait:               int(retryWait),
		OldestPendingAgeSeconds: ageSec,
	}, nil
}

func parseClaimedTaskPositional(vals []any) (task.Task, error) {
	if len(vals) < 13 {
		return task.Task{}, fmt.Errorf("unexpected claimed task fields count: %d", len(vals))
	}

	asStr := func(v any) string {
		switch x := v.(type) {
		case string:
			return x
		case int64:
			return strconv.FormatInt(x, 10)
		default:
			return ""
		}
	}

	var t task.Task
	t.ID = asStr(vals[0])
	t.Type = asStr(vals[1])
	if rawPayload := asStr(vals[2]); rawPayload != "" {
		t.Payload = json.RawMessage(rawPayload)
	} else {
		t.Payload = json.RawMessage(`{}`)
	}
	t.IdempotencyKey = asStr(vals[3])
	t.Status = asStr(vals[4])

	if v := asStr(vals[5]); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse attempts %q: %w", v, err)
		}
		t.Attempts = n
	}

	if v := asStr(vals[6]); v != "" {
		us, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse available_at_us %q: %w", v, err)
		}
		t.AvailableAt = time.UnixMicro(us).UTC()
	}

	if v := asStr(vals[7]); v != "" {
		errCopy := v
		t.LastError = &errCopy
	}

	if v := asStr(vals[8]); v != "" {
		us, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse last_attempt_at_us %q: %w", v, err)
		}
		ts := time.UnixMicro(us).UTC()
		t.LastAttemptAt = &ts
	}

	if v := asStr(vals[9]); v != "" {
		wCopy := v
		t.WorkerID = &wCopy
	}

	if v := asStr(vals[10]); v != "" {
		us, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse lease_expires_at_us %q: %w", v, err)
		}
		ts := time.UnixMicro(us).UTC()
		t.LeaseExpiresAt = &ts
	}

	if v := asStr(vals[11]); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse fencing_token %q: %w", v, err)
		}
		t.FencingToken = n
	}

	if v := asStr(vals[12]); v != "" {
		us, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse created_at_us %q: %w", v, err)
		}
		ts := time.UnixMicro(us).UTC()
		t.CreatedAt = &ts
	}

	return t, nil
}

func parseTaskFromFlatFields(flat []any) (task.Task, error) {
	if len(flat)%2 != 0 {
		return task.Task{}, fmt.Errorf("odd number of hash fields: %d", len(flat))
	}
	fields := make(map[string]string, len(flat)/2)
	for i := 0; i < len(flat); i += 2 {
		k, ok1 := flat[i].(string)
		v, ok2 := flat[i+1].(string)
		if ok1 && ok2 {
			fields[k] = v
		}
	}
	return parseTaskFromMap(fields)
}

func parseTaskFromMap(fields map[string]string) (task.Task, error) {
	var t task.Task
	t.ID = fields["id"]
	t.Type = fields["type"]
	if rawPayload, ok := fields["payload"]; ok && rawPayload != "" {
		t.Payload = json.RawMessage(rawPayload)
	} else {
		t.Payload = json.RawMessage(`{}`)
	}
	t.IdempotencyKey = fields["idempotency_key"]
	t.Status = fields["status"]

	if v := fields["attempts"]; v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse attempts %q: %w", v, err)
		}
		t.Attempts = n
	}

	if v := fields["fencing_token"]; v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse fencing_token %q: %w", v, err)
		}
		t.FencingToken = n
	}

	if v := fields["available_at_us"]; v != "" {
		us, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse available_at_us %q: %w", v, err)
		}
		t.AvailableAt = time.UnixMicro(us).UTC()
	}

	if v, ok := fields["last_error"]; ok && v != "" {
		errCopy := v
		t.LastError = &errCopy
	}

	if v := fields["last_attempt_at_us"]; v != "" {
		us, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse last_attempt_at_us %q: %w", v, err)
		}
		ts := time.UnixMicro(us).UTC()
		t.LastAttemptAt = &ts
	}

	if v, ok := fields["worker_id"]; ok && v != "" {
		wCopy := v
		t.WorkerID = &wCopy
	}

	if v := fields["lease_expires_at_us"]; v != "" {
		us, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse lease_expires_at_us %q: %w", v, err)
		}
		ts := time.UnixMicro(us).UTC()
		t.LeaseExpiresAt = &ts
	}

	if v := fields["created_at_us"]; v != "" {
		us, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse created_at_us %q: %w", v, err)
		}
		ts := time.UnixMicro(us).UTC()
		t.CreatedAt = &ts
	}

	if v := fields["completed_at_us"]; v != "" {
		us, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return task.Task{}, fmt.Errorf("parse completed_at_us %q: %w", v, err)
		}
		ts := time.UnixMicro(us).UTC()
		t.CompletedAt = &ts
	}

	return t, nil
}

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

// computeIdempotencyHash produces a canonical digest of (taskType, payload) matching
// PostgreSQL JSONB structural equality (key-order and whitespace insensitive).
func computeIdempotencyHash(taskType string, payload json.RawMessage) string {
	canonical := canonicalizeJSON(payload)
	h := sha256.New()
	h.Write([]byte(taskType))
	h.Write([]byte{0})
	h.Write(canonical)
	return hex.EncodeToString(h.Sum(nil))
}

func canonicalizeJSON(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte(`{}`)) {
		return []byte(`{}`)
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return trimmed
	}

	var buf bytes.Buffer
	writeCanonicalJSON(&buf, parsed)
	return buf.Bytes()
}

func writeCanonicalJSON(buf *bytes.Buffer, v any) {
	switch val := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			kb, _ := json.Marshal(k)
			buf.Write(kb)
			buf.WriteByte(':')
			writeCanonicalJSON(buf, val[k])
		}
		buf.WriteByte('}')
	case []any:
		buf.WriteByte('[')
		for i, item := range val {
			if i > 0 {
				buf.WriteByte(',')
			}
			writeCanonicalJSON(buf, item)
		}
		buf.WriteByte(']')
	case json.Number:
		buf.WriteString(val.String())
	default:
		b, _ := json.Marshal(val)
		buf.Write(b)
	}
}
