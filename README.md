# GoTask

A PostgreSQL-backed distributed task queue in Go with lease-based crash recovery, two-layer idempotency, automatic retries, a Dead Letter Queue (DLQ), and Prometheus metrics.

## Key Features

- **Concurrent Workers & Safe Claiming:** Multiple workers poll PostgreSQL concurrently and claim one ready task at a time without double-picking or blocking one another. Each poll also reclaims expired tasks from crashed workers or moves exhausted ones to failed.
- **Leases & Fencing:** Every claimed task receives a time-limited lease and an incrementing fencing token. Workers run background heartbeats to extend leases on long-running jobs, and any slow or crashed worker with an expired lease is prevented from overwriting the task later.
- **Two-Layer Idempotency:** Task submissions require an idempotency key so duplicate requests return the existing task instead of creating copies, while rejecting mismatched payloads. On the execution side, email delivery tasks track a unique delivery key so retries or crash recoveries never duplicate side effects.
- **Retries & Dead Letter Queue (DLQ):** Retryable errors are rescheduled for later using exponential backoff with jitter, allowing workers to immediately move on to other tasks. Permanent failures and tasks that exhaust all retry attempts enter the Dead Letter Queue, where they can be inspected and manually retried while keeping their failure history.
- **Graceful Shutdown:** On shutdown, the server stops accepting new task submissions and manual DLQ retries while keeping read endpoints available. Active workers continue heartbeating and draining in-flight tasks up to a timeout, leaving any unfinished tasks to recover safely once their leases expire.
- **Observability:** Exposes Prometheus metrics (task throughput, execution latency, queue depth, busy workers, and lease recoveries) backed by a periodic queue stats poller, alongside structured JSON logging.

## Architecture

![GoTask Architecture](docs/architecture.svg)

### Task Lifecycle

![Task Lifecycle](docs/task-lifecycle.svg)

## Tech Stack

- **Language:** Go 1.27
- **Database:** PostgreSQL 17
- **Migrations:** golang-migrate
- **Observability:** Prometheus & structured JSON logging
- **Tooling:** Docker Compose & Task

## Quick Start

### 1. Prerequisites

- Go 1.27+
- Docker & Docker Compose
- [Task](https://taskfile.dev/) (optional, wraps common commands)

### 2. Configure & Start PostgreSQL

Copy `.env.example` to `.env` if needed, then start Postgres and apply migrations:

```sh
cp .env.example .env
task migrate-up
```

Without `task`:

```sh
docker compose up -d postgres
docker compose run --rm migrate -path=/migrations -database="postgres://gotask:gotask_dev_password@postgres:5432/gotask?sslmode=disable" up
```

### 3. Run the Server

```sh
task run
# or: go run ./cmd/gotask/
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
| `GET` | `/health` | Health check (`{"status":"ok"}`) |

Built-in simulated task types (`internal/simulation`): `email.send`, `report.generate`, `image.process`, and `hash.sha256` (CPU-bound SHA-256 hashing for `HASH_ITERATIONS`, default `600000`).

## Testing & Benchmark

```sh
# Run unit, integration, and e2e tests (PostgreSQL must be running for DB tests, or pass -short)
task test
task test-race

# Run the built-in load benchmark against a running server (defaults to hash.sha256 and reads .env / env vars)
go run ./cmd/performance/
go run ./cmd/performance/ -tasks 5000 -tasks-per-sec 100 -duration 30s -failure-rate 10 -url http://localhost:8080
```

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
  dbcheck/         # PostgreSQL connectivity check CLI
  performance/     # Concurrent submission & polling benchmark CLI
docs/              # Architecture and task lifecycle diagrams
internal/
  api/             # HTTP server, routes, request validation, shutdown gating
  config/          # Environment variable loading & cross-field validation
  handler/         # Task type -> handler registry
  logging/         # Structured JSON slog logger & field keys
  metrics/         # Prometheus collector & /metrics handler
  queue/           # Standalone bounded in-memory FIFO queue
  service/         # Task submission orchestration
  simulation/      # Simulated email.send, report.generate, image.process, hash.sha256 handlers
  storage/postgres/ # PostgreSQL pool, task claiming, leases, DLQ, and stats
  task/            # Task model, status constants, error types, retry backoff policy
  worker/          # Poll loop, panic recovery, lease heartbeat, graceful drain
migrations/        # SQL up/down schema migrations (000001 - 000006)
test/e2e/          # End-to-end tests against PostgreSQL (DLQ, idempotency, metrics)
```
