# Workflow Engine — Roadmap

A prioritized list of everything not yet implemented, organized by theme. Items
within each phase are roughly ordered by dependency — earlier items unblock
later ones.

---

## Phase 1 — Production Durability

The single most important gap between the current engine and a production
deployment. Everything in this phase is enabled by the ports/adapters
architecture already in place — no design changes needed, just new
implementations of existing traits.

### 1.1 Postgres `StateStore`

**What**: Replace `MemoryStateStore` with a persistent adapter backed by
PostgreSQL. `migrations/` is already reserved.

**Why**: `MemoryStateStore` loses all run state on server restart — every
in-flight workflow is orphaned, every checkpoint is gone.

**Scope**:
- Implement `StateStore` + `RunReader` traits in `src/postgres.rs`
- Schema: `runs`, `steps`, `idempotency_keys` tables
- Wire up in `examples/http-server/src/main.rs` behind a `DATABASE_URL` env var
- Keep `MemoryStateStore` as the default for local development

**Unlocks**: 1.2, 1.3, horizontal scaling (Phase 3)

---

### 1.2 Durable `ctx.sleep()` for TypeScript Workers

**What**: Persist sleep deadlines to the `StateStore` so a worker restart
mid-sleep resumes from the remaining duration rather than re-executing the
full sleep from scratch.

**Current behavior**: `ctx.sleep("wait", 86_400_000)` is an in-process
`setTimeout`. A worker restart re-runs the sleep from zero.

**Scope**:
- Add `sleep` record type to `StepRecord` (or a new `SleepRecord` table)
- On wake: check stored deadline, skip sleep if already past
- Worker: `POST /runs/:id/sleeps` to register deadline; poll or use
  `GET /internal/lease/:workflow` extended to include wake-time metadata

---

### 1.3 Durable Scheduling

**What**: `POST /schedule/:workflow` currently uses an in-process
`tokio::time::sleep`. A server restart silently drops all scheduled runs.

**Current behavior**: Scheduled runs are lost on restart.

**Scope**:
- Persist scheduled runs in the `StateStore` with a `scheduled_at` timestamp
- On startup, load all pending scheduled runs and re-arm their timers
- Long-term: replace in-process timers with a polling loop over the DB

---

## Phase 2 — Security

Required before any public-facing deployment.

### 2.1 Authentication

**What**: The `/internal/workers`, `/trigger/:workflow`, and admin endpoints
are currently unauthenticated — any process can register as a worker or
trigger any workflow.

**Scope**:
- API key middleware on all routes (header: `Authorization: Bearer <key>`)
- Separate keys for client callers vs. internal worker registration
- Key rotation support
- Worker SDK: `WorkerOptions.apiKey` / `ClientOptions.apiKey`

---

### 2.2 Authorization

**What**: After authentication, restrict which workflows a caller can trigger
and which a worker can register for.

**Scope**:
- Per-key workflow allowlists
- Separate admin-only key for pause/resume/drain/dead-letter endpoints
- Role system: `worker`, `caller`, `admin`

---

### 2.3 SSRF Protection for `ctx.fetch`

**What**: `POST /internal/fetch/:run_id` currently allows workers to request
any URL including internal network addresses — a server-side request forgery
vector.

**Scope**:
- URL allowlist / denylist config (env var or config file)
- Block RFC-1918 ranges (10.x, 172.16.x, 192.168.x) and localhost by default
- Configurable per deployment

---

## Phase 3 — Horizontal Scaling

Enables running multiple engine instances behind a load balancer.

### 3.1 Distributed Locking

**What**: `Orchestrator` currently uses in-process `Mutex` for concurrency
enforcement. Multiple instances will double-count active runs and exceed
`concurrency_limit`.

**Scope**:
- Distributed lock adapter (Redis `SET NX` or Postgres advisory locks)
- Abstract behind a `DistributedLock` trait in `src/ports.rs`
- Enforce concurrency limits atomically across instances

---

### 3.2 Worker-to-Instance Affinity (or Stateless Queues)

**What**: `RemoteHub` keeps in-process channels (`mpsc`) — a run enqueued
on instance A can only be leased by a worker connected to instance A.

**Scope (Option A — Redis queues)**:
- Replace `mpsc` channels with Redis lists per workflow
- Workers long-poll any instance; runs are dispatched from the shared queue
- Simpler, lower latency

**Scope (Option B — sticky routing)**:
- Route workers to specific instances via consistent hashing
- More complex, avoids Redis dependency

---

### 3.3 Multi-Instance Event Bus

**What**: `MemoryEventBus` is in-process. `ctx.waitForEvent` on instance A
won't receive events published on instance B.

**Scope**:
- Redis Pub/Sub or Postgres `LISTEN`/`NOTIFY` adapter for `EventPublisher` + `EventSubscriber`
- Fan-out across instances

---

## Phase 4 — Observability

### 4.1 Structured Metrics

**What**: `GET /metrics` returns raw run counts. No time-series data, no
per-workflow breakdown, no step-level metrics.

**Scope**:
- Prometheus `/metrics` endpoint (counters, histograms)
- Per-workflow: run rate, failure rate, p50/p95/p99 duration
- Per-step: execution time, cache hit rate
- `ctx.fetch` latency histogram

---

### 4.2 Distributed Tracing

**What**: No trace context propagation across workflow → step → sub-call
boundaries.

**Scope**:
- OpenTelemetry spans for `trigger`, `step`, `ctx.fetch`, `ctx.call`
- Propagate `traceparent` through worker protocol headers
- Export to Jaeger / OTLP

---

### 4.3 Dashboard

**What**: No visual interface for monitoring runs, replaying failures, or
inspecting step history.

**Scope**:
- Read-only web UI (separate service or embedded in http-server)
- Run list with filter/search (workflow, status, date range)
- Run detail: step trace, input/output, retry history
- Dead-letter queue viewer with one-click requeue
- Live run activity feed (SSE or WebSocket)

---

## Phase 5 — Developer Experience

### 5.1 Remote Workflow Cancellation Signal

**What**: `ctx.parallel` with `FailFast` cancels Rust futures correctly but
does not notify TypeScript workers that their run was cancelled. The worker
continues executing until it tries to complete and gets a 404.

**Current behavior**: Cancelled run on the engine side; worker keeps running.

**Scope**:
- Add `GET /internal/cancel-signal/:run_id` long-poll endpoint
- Worker polls this alongside the handler execution (race with `AbortController`)
- Cancel the in-flight handler when the signal arrives

---

### 5.2 Additional Language SDKs

**What**: The worker protocol (lease/complete/steps) is language-agnostic but
only TypeScript has a full SDK today.

**Scope**:
- Python SDK (`workflow-engine-python`)
- Go SDK (`workflow-engine-go`)
- Rust client SDK (for triggering from Rust without embedding the engine)

Each SDK needs: `createWorker`, `defineWorkflow`, `ctx.step`, `ctx.sleep`,
`ctx.waitForEvent`, `ctx.call`, `ctx.fetch`.

---

### 5.3 gRPC / Alternative Protocol Adapter

**What**: HTTP is the only transport. High-throughput internal services may
prefer gRPC.

**Scope**:
- `examples/grpc-server/` — same engine, gRPC surface
- Proto definitions mirroring the HTTP API
- Bidirectional streaming for lease/complete (eliminates long-polling)

---

### 5.4 `ctx.fetch` Enhancements

**What**: Current `ctx.fetch` supports text bodies only. Binary responses,
streaming, and form data are not supported.

**Scope**:
- Base64-encoded binary response option
- `multipart/form-data` request body
- Response streaming (for large downloads — chunk to `StateStore`)
- Per-request redirect policy (`follow`, `manual`, `error`)
- Retry on transient HTTP errors (5xx) before checkpointing failure

---

### 5.5 Workflow Versioning

**What**: Deploying a new version of a workflow while old runs are in-flight
can produce replay mismatches — a retried run may hit different step names or
ordering.

**Scope**:
- `version` field on `WorkflowDefinition` (already in the type, not enforced)
- Engine pins a run to the workflow version that triggered it
- Old workers keep running their version; new workers run the new version
- Version mismatch warning in run history

---

## Phase 6 — Platform Features

### 6.1 Multi-Tenancy / Environments

**What**: Single namespace for all workflows and runs. No isolation between
tenants or environments (dev/staging/prod).

**Scope**:
- Environment concept: workflows and runs scoped to an environment ID
- Separate API keys per environment
- `GET /runs?environment=prod` filtering

---

### 6.2 Workflow Batching

**What**: No native support for processing items in batches — currently
requires manual fan-out with `ctx.parallel` or `Promise.all`.

**Scope**:
- `POST /trigger-batch/:workflow` — trigger N runs in one request
- Optional: batch-aware worker lease that delivers multiple items per poll

---

### 6.3 Cron Scheduling

**What**: `POST /schedule/:workflow` triggers once at a specific time. No
recurring schedule support.

**Scope**:
- Cron expression support on workflow registration
- `on: { cron: "0 9 * * MON-FRI" }` in TypeScript SDK
- Persisted schedule table; polling loop fires triggers on time

---

## Summary Table

| # | Item | Effort | Priority |
|---|---|---|---|
| 1.1 | Postgres StateStore | Large | Critical |
| 1.2 | Durable ctx.sleep() | Medium | High |
| 1.3 | Durable scheduling | Small | High |
| 2.1 | Authentication | Medium | Critical |
| 2.2 | Authorization | Medium | High |
| 2.3 | SSRF protection for ctx.fetch | Small | High |
| 3.1 | Distributed locking | Medium | Medium |
| 3.2 | Stateless worker queues | Large | Medium |
| 3.3 | Multi-instance event bus | Medium | Medium |
| 4.1 | Structured metrics | Medium | Medium |
| 4.2 | Distributed tracing | Medium | Low |
| 4.3 | Dashboard | Large | Medium |
| 5.1 | Remote cancellation signal | Small | Medium |
| 5.2 | Additional language SDKs | Large | Medium |
| 5.3 | gRPC adapter | Large | Low |
| 5.4 | ctx.fetch enhancements | Small | Low |
| 5.5 | Workflow versioning | Medium | Medium |
| 6.1 | Multi-tenancy | Large | Low |
| 6.2 | Workflow batching | Small | Low |
| 6.3 | Cron scheduling | Medium | Medium |

**Effort**: Small = days, Medium = 1–2 weeks, Large = 3+ weeks
**Priority**: Critical = blocks production use, High = strongly recommended before public deployment, Medium = quality-of-life, Low = nice to have
