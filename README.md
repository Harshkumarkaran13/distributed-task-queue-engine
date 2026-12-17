# Distributed Task Queue Engine

A Go task queue with a gRPC API, PostgreSQL job state, Redis Streams delivery, JWT authentication, Prometheus metrics, retry scheduling, and a KEDA worker scaling example.

## What is included

- **API** - submit, inspect, list, and cancel jobs through authenticated gRPC methods.
- **Durable submission** - jobs and outbox events are committed together in PostgreSQL. The dispatcher publishes outbox events to Redis Streams.
- **Workers** - consumer-group workers claim jobs, record attempts, store results, and retry failed work with capped exponential backoff.
- **Recovery** - stale Redis pending entries can be reclaimed. PostgreSQL leases prevent two active workers from starting the same job at once.
- **Metrics** - Prometheus counters and execution-duration histograms are exposed on a separate HTTP port.
- **Autoscaling example** - Kubernetes Deployment and KEDA ScaledObject use Redis consumer-group lag to scale workers.
- **Local setup** - Docker Compose starts PostgreSQL, Redis, the API, and a worker. The `taskctl` and `token` commands are also included in the container image.

## Architecture

```mermaid
flowchart LR
    Client -->|gRPC + JWT| API
    API -->|job + outbox in one transaction| PG[(PostgreSQL)]
    API -->|publish outbox| Redis[(Redis Streams)]
    Redis -->|consumer group| Worker
    Worker -->|claim, attempts, result| PG
    Worker -->|acknowledge| Redis
    Prometheus -->|scrape| API
    Prometheus -->|scrape| Worker
    KEDA -->|consumer-group lag| Redis
    KEDA -->|scale| Worker
```

## Run locally

1. Copy `.env.example` to `.env` and set `JWT_SECRET` to a random value with at least 32 bytes.
2. Start the services:

   ```sh
   docker compose up --build
   ```

3. In another shell, generate a token inside the API container. The command prints a JWT; pass it to `taskctl`:

   ```sh
   docker compose exec api /app/token -subject developer
   docker compose exec api /app/taskctl submit -token "PASTE_TOKEN_HERE" -payload '{"type":"echo","value":"hello"}'
   docker compose exec api /app/taskctl list -token "PASTE_TOKEN_HERE"
   ```

   The response includes the job UUID. Inspect it with:

   ```sh
   docker compose exec api /app/taskctl get -token "PASTE_TOKEN_HERE" -id JOB_UUID
   ```

The built-in `echo` handler returns the submitted `value` and the worker ID. The `fail` handler intentionally fails and demonstrates retry behavior. A payload without a `type` uses `echo`.

## gRPC API

The schema is in [`proto/taskqueue/v1/taskqueue.proto`](proto/taskqueue/v1/taskqueue.proto). Methods accept and return `google.protobuf.Struct`, so clients can send JSON-like objects without generated job model types. Each RPC requires an `authorization: Bearer <JWT>` metadata entry.

| Method | Request fields | Response |
| --- | --- | --- |
| `SubmitJob` | `queue` (optional grouping label; all labels use the shared stream and worker group), `payload` (required JSON object, up to 1 MiB), `max_attempts` (1-20, default 5), `scheduled_at` (optional RFC3339) | `{ "job": { ... } }` |
| `GetJob` | `id` (UUID) | `{ "job": { ... } }` |
| `ListJobs` | `queue`, `status`, `limit` (1-100, default 25) | `{ "jobs": [ ... ] }` |
| `CancelJob` | `id` (UUID) | `{ "job": { ... } }` |

Jobs move through `queued`, `running`, `succeeded`, `failed`, or `cancelled`. A running job cannot be cancelled. The gRPC listener uses plaintext for the local Compose setup; terminate TLS in front of it before exposing it outside a trusted network.

The included command-line client can also be built and run from the source tree with Go 1.27 or newer:

```sh
export JWT_SECRET='use-the-same-secret-as-the-api'
export TASKQUEUE_TOKEN="$(go run ./cmd/token -subject developer)"
go run ./cmd/taskctl submit -payload '{"type":"echo","value":"hello"}'
go run ./cmd/taskctl list -status succeeded
```

PowerShell equivalent:

```powershell
$env:JWT_SECRET = "use-the-same-secret-as-the-api"
$env:TASKQUEUE_TOKEN = (go run ./cmd/token -subject developer).Trim()
go run ./cmd/taskctl submit -payload '{"type":"echo","value":"hello"}'
```

## Add a task type

Implement `worker.Handler`, register it in `cmd/worker`, and submit a payload with a matching `type` field:

```json
{"type":"send_email","recipient":"person@example.com"}
```

Handlers receive the full job record, including its UUID, so they can use the job ID as an idempotency key. The queue delivers work at least once. A worker can repeat a task if it finishes the side effect but loses its connection before recording success or acknowledging the stream entry. Make handlers idempotent when they perform external side effects.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | required | PostgreSQL connection string |
| `REDIS_URL` | required | Redis connection URL |
| `JWT_SECRET` | required, 32 bytes minimum | HMAC key for API tokens |
| `REDIS_STREAM` | `taskqueue:jobs` | Redis Stream name |
| `REDIS_GROUP` | `task-workers` | Consumer group name |
| `GRPC_ADDR` | `:9090` | API gRPC listener |
| `METRICS_ADDR` | `:9091` | Metrics and health HTTP listener |
| `OUTBOX_BATCH_SIZE` | `100` | Maximum outbox events per dispatch cycle |
| `POLL_INTERVAL` | `500ms` | Outbox and worker polling interval |
| `RECLAIM_IDLE` | `30s` | Minimum pending-entry idle time before reclaim |
| `JOB_LEASE_DURATION` | `5m` | Database execution lease; must exceed handler timeout |
| `HANDLER_TIMEOUT` | `2m` | Maximum duration of a handler call |
| `RETRY_INITIAL` | `2s` | First retry delay |
| `RETRY_MAXIMUM` | `5m` | Maximum retry delay |

The API exposes `/healthz`, `/readyz`, and `/metrics` on its metrics listener. Workers expose `/healthz` and `/metrics` on their own metrics listener. Useful metrics include `taskqueue_jobs_submitted_total`, `taskqueue_outbox_events_published_total`, `taskqueue_job_attempts_total`, and `taskqueue_job_duration_seconds`.

## Kubernetes and KEDA

The manifests in `k8s/` provide a worker Deployment, metrics Service, and ScaledObject. They assume KEDA is installed, Redis 7 or newer is reachable from the cluster, and the `taskqueue-secrets` Secret contains `database-url`, `redis-url`, and `redis-password`. Change the image reference and Redis host to match the cluster, then apply the worker and scaler manifests. The scaler uses Redis consumer-group lag with a target of 10 waiting entries and keeps at least one worker online.

## Delivery semantics

PostgreSQL is the source of truth for job state. The outbox closes the gap between saving a job and publishing its stream entry; a crash between Redis `XADD` and the outbox commit can create a duplicate event. Workers use a database lease and terminal job status to avoid unnecessary duplicate execution. Handler side effects still need application-level idempotency because message delivery is at least once.
