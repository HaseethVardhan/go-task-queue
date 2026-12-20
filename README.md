# GoTask

A distributed task queue in Go supporting **PostgreSQL** and **Redis** storage backends with lease-based crash recovery, two-layer idempotency, automatic retries, a Dead Letter Queue (DLQ), and Prometheus metrics.

## Key Features

- **Pluggable Storage Backends:** Select between PostgreSQL (`STORAGE_BACKEND=postgres`) and Redis (`STORAGE_BACKEND=redis`) through configuration without changing worker or API service logic.
- **Concurrent Workers & Safe Claiming:** Multiple workers claim ready tasks concurrently without double-picking (PostgreSQL transactions with `FOR UPDATE SKIP LOCKED`; Redis atomic Lua scripts over Sorted Sets and Hashes). An in-process sequence-guarded `Notifier` wakes idle workers immediately on new submissions, scheduled retries, and manual DLQ retries, paired with jittered adaptive fallback polling (`WORKER_POLL_INTERVAL` backing off up to `1s`) to eliminate idle polling waste. Each claim pass also reclaims a bounded batch of expired tasks from crashed workers or moves exhausted ones to `failed`.
- **Leases & Fencing:** Every claimed task receives a time-limited lease and an incrementing fencing token. Workers arm a lazy heartbeat timer and only spawn background lease-renewal goroutines when execution exceeds `WORKER_HEARTBEAT_INTERVAL`, while fencing tokens prevent slow or crashed workers with expired leases from overwriting tasks later.
- **Two-Layer Idempotency:** Task submissions require an idempotency key so duplicate requests return the existing task instead of creating copies, while rejecting mismatched payloads. On the execution side, `email.send` tasks track a unique delivery key so retries or crash recoveries never duplicate side effects.
- **Delivery Semantics:** Provides **at-least-once** task execution. If a worker crashes after performing an external side effect and before completing the task, another worker will reclaim and re-execute the task after lease expiration (making downstream idempotency keys essential for side-effecting handlers).
- **Retries & Dead Letter Queue (DLQ):** Retryable errors are rescheduled for later using exponential backoff with decorrelated jitter, allowing workers to immediately move on to other tasks. Permanent failures and tasks that exhaust all retry attempts enter the Dead Letter Queue, where they can be inspected and manually retried while keeping their failure history.
- **Graceful Shutdown:** On shutdown, the server stops accepting new task submissions and manual DLQ retries while keeping read endpoints available. Active workers continue heartbeating and draining in-flight tasks up to a timeout, leaving any unfinished tasks to recover safely once their leases expire.
- **Observability:** Exposes Prometheus metrics (task throughput, execution latency, repository operation latency, queue depth, busy workers, lease recoveries, and PostgreSQL/Redis pool statistics) backed by a periodic queue stats poller, alongside batched async structured JSON logging (`AsyncWriter`) with level-guarded `LogAttrs` to avoid blocking hot paths.

## Architecture

![GoTask Architecture](docs/architecture.svg)

### Task Lifecycle

![Task Lifecycle](docs/task-lifecycle.svg)

## Tech Stack

- **Language:** Go 1.27
- **Storage Backends:** PostgreSQL 17 (`pgx/v5`) & Redis 7 (`go-redis/v9`)
- **Migrations:** golang-migrate (PostgreSQL)
- **Observability:** Prometheus & structured JSON logging
- **Tooling:** Docker Compose & Task

## Quick Start

### 1. Prerequisites

- Go 1.27+
- Docker & Docker Compose
- [Task](https://taskfile.dev/) (optional, wraps common commands)

### 2. Configure Storage Backend

Copy `.env.example` to `.env` and choose `STORAGE_BACKEND=postgres` (default) or `STORAGE_BACKEND=redis`:

```env
STORAGE_BACKEND=postgres
# Redis settings (used when STORAGE_BACKEND=redis)
REDIS_ADDR=localhost:6379
REDIS_PASSWORD=
REDIS_DB=0
```

#### Option A: PostgreSQL

```sh
task migrate-up
```

Without `task`:

```sh
docker compose up -d postgres
docker compose run --rm migrate -path=/migrations -database="postgres://gotask:gotask_dev_password@postgres:5432/gotask?sslmode=disable" up
```

#### Option B: Redis

```sh
task redis-up
# or: docker compose up -d redis
```

### 3. Run the Server

```sh
go run ./cmd/gotask/
# or with Task (starts postgres): task run
```

### 4. Submit a Task

```sh
curl -i -X POST http://localhost:8080/tasks \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: welcome-email-1" \
  -d '{"type":"email.send","payload":{"to":"user@example.com"}}'
```

## API Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `POST` | `/tasks` | Submit a task (`Idempotency-Key` header required; body `{ "type": "...", "payload": {...} }`) |
| `GET` | `/tasks/{id}` | Fetch task status, attempts, and error metadata |
| `GET` | `/dlq` | List failed tasks (`?limit=50&offset=0`) |
| `GET` | `/dlq/{id}` | Inspect a single failed task |
| `POST` | `/dlq/{id}/retry` | Reset a failed task to `pending` (`attempts = 0`, error history preserved) |
| `GET` | `/metrics` | Prometheus metrics endpoint |
| `GET` | `/health` | Health check (`{"status":"ok","backend":"postgres\|redis"}`) |

Built-in simulated task types (`internal/simulation`): `email.send`, `report.generate`, `image.process`, and `hash.sha256` (CPU-bound SHA-256 hashing for `HASH_ITERATIONS`, default `600000`).

## Storage Backends & Persistence

### Redis Data Model

The Redis backend (`internal/storage/redis`) preserves GoTask's state model (`pending`, `processing`, `retry_wait`, `completed`, `failed`) without duplicating complete task payloads:

- `gotask:task:{id}` (**Hash**): Single source of truth for task metadata and JSON payload.
- `gotask:pending` (**Sorted Set**): Ready/scheduled pending task IDs scored by `available_at` (Unix microseconds).
- `gotask:retry_wait` (**Sorted Set**): Delayed retry task IDs scored by `available_at` (Unix microseconds).
- `gotask:processing` (**Sorted Set**): Active in-flight task IDs scored by `lease_expires_at` (Unix microseconds) for O(log N) lease expiration checks.
- `gotask:dlq` (**Sorted Set**): Failed task IDs scored for descending DLQ pagination.
- `gotask:idem:{key}` & `gotask:email_delivery:{key}` (**Strings**): Submission and execution idempotency keys mapping to task IDs without duplicating payloads; submission idempotency checks canonicalized JSON equality atomically in Lua.
- **Lua scripts** (`redis.NewScript`): Provide atomic claiming (bounded expired-lease reaping, tie-free fast-path ZSET selection, and positional `HMGET` without `HGETALL` overhead), creation without redundant read-back, lease renewal, fencing-checked completion/retry/failure, DLQ manual retry, and queue depth stats.

### Durability Guarantees: PostgreSQL vs. Redis

- **PostgreSQL (`compose.yaml`)**: Uses WAL with `synchronous_commit=on` by default, flushing each committed transaction to disk (`fsync`) before acknowledging the write.
- **Redis (`compose.yaml`)**: Mounts a persistent volume (`redis_data:/data`) with AOF enabled (`--appendonly yes --appendfsync everysec` by default, plus RDB snapshots `--save 60 1`). With `appendfsync everysec`, up to ~1 second of recent writes may be lost on sudden OS/power crash (whereas clean container shutdown flushes AOF/RDB). Set `REDIS_APPENDFSYNC=always` in `.env` for per-write `fsync` at higher write latency.

## Testing & Benchmark

```sh
# Run unit tests without external services
go test -short ./...

# Run full unit, contract, integration, and e2e tests (requires PostgreSQL & Redis running)
task test
task test-race

# Run the built-in load benchmark against a running server (defaults to hash.sha256 and reads .env / env vars)
go run ./cmd/performance/
go run ./cmd/performance/ -tasks 5000 -tasks-per-sec 100 -duration 30s -failure-rate 10 -url http://localhost:8080
```

To compare PostgreSQL and Redis fairly under identical workloads, keep `.env` workload settings (`WORKER_COUNT`, `HASH_ITERATIONS`, `RETRY_*`, `PERF_*`) identical and switch only `STORAGE_BACKEND=postgres` vs. `STORAGE_BACKEND=redis` when starting `./cmd/gotask/`. `cmd/performance` reports the active backend, throughput, average/P50/P95/P99 latency, CPU/memory utilization, repository operation latencies, and backend pool statistics.

## Profiling (pprof)

GoTask supports Go's built-in `net/http/pprof` endpoints on a dedicated localhost-only HTTP server (`127.0.0.1:6060` by default), separate from the public GoTask API server.

Enable profiling via environment variables (in `.env` or your shell):

```powershell
$env:PPROF_ENABLED="true"
$env:PPROF_ADDR="127.0.0.1:6060"
$env:PPROF_MUTEX_ENABLED="false"
$env:PPROF_BLOCK_ENABLED="false"
go run ./cmd/gotask/
```

> **Note:** Mutex and block profiling are disabled by default to avoid extra runtime overhead. Set `PPROF_MUTEX_ENABLED=true` before collecting mutex profiles and `PPROF_BLOCK_ENABLED=true` before collecting block profiles.

### Collecting Profiles (PowerShell)

**CPU profile (60 seconds):**
```powershell
go tool pprof -seconds=60 http://localhost:6060/debug/pprof/profile
```

**Heap profile:**
```powershell
go tool pprof http://localhost:6060/debug/pprof/heap
```

**Goroutine profile:**
```powershell
Invoke-WebRequest http://localhost:6060/debug/pprof/goroutine?debug=1 -OutFile goroutines.txt
```

**Mutex profile (requires `PPROF_MUTEX_ENABLED=true`):**
```powershell
go tool pprof http://localhost:6060/debug/pprof/mutex
```

**Block profile (requires `PPROF_BLOCK_ENABLED=true`):**
```powershell
go tool pprof http://localhost:6060/debug/pprof/block
```

### Basic `pprof` Interactive Commands

- `top` — show functions consuming the most flat (self) CPU/memory/time.
- `top -cum` — sort by cumulative usage (including callees).
- `list functionName` — show line-by-line annotated source for functions matching `functionName`.
- `web` — open a visual call graph in your browser (requires [Graphviz](https://graphviz.org/) installed and on `PATH`).

## Project Structure

```text
cmd/
  gotask/          # Main server + worker pool + metrics refresher binary
  dbcheck/         # Storage connectivity check CLI (PostgreSQL & Redis)
  performance/     # Concurrent submission & polling benchmark CLI
docs/              # Architecture and task lifecycle diagrams
internal/
  api/             # HTTP server, routes, request validation, shutdown gating
  config/          # Environment variable loading & cross-field validation
  handler/         # Task type -> handler registry
  logging/         # Structured JSON slog logger, batched AsyncWriter & field keys
  metrics/         # Prometheus collector & /metrics handler
  queue/           # Standalone bounded in-memory FIFO queue
  service/         # Task submission orchestration
  simulation/      # Simulated email.send, report.generate, image.process, hash.sha256 handlers
  storage/         # Shared TaskRepository interface and QueueStats contract
    postgres/      # PostgreSQL pool, task claiming, leases, DLQ, and stats
    redis/         # Redis client, Lua atomic scripts, task claiming, leases, DLQ, and stats
    repotest/      # Shared repository contract test suite for all backends
  task/            # Task model, status constants, error types, retry backoff policy
  worker/          # Event-driven wakeup Notifier, adaptive poll loop, panic recovery, lazy heartbeat, graceful drain
migrations/        # SQL up/down schema migrations (000001 - 000007)
test/e2e/          # End-to-end tests against PostgreSQL (DLQ, idempotency, metrics)
```
