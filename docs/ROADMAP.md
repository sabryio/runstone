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
- Wire up in `crates/runstone-http/src/composition/builder.rs` behind a `DATABASE_URL` env var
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

### 1.4 SQLite `StateStore`

**What**: Lightweight persistent adapter backed by SQLite. Solves the
"restart loses runs" problem for local development, demos, and single-node
deployments without requiring a PostgreSQL server.

**Why**: Much smaller PR than Postgres but immediately addresses the #1
evaluator objection. Ships as an additional adapter alongside memory.

**Scope**:
- Implement `StateStore` + `RunReader` traits in `src/adapters/sqlite/`
- Single-file database (e.g., `workflow.db`), schema mirrors Postgres design
- Wire up behind a `DATABASE_URL=sqlite://workflow.db` env var
- Keep `MemoryStateStore` as the default for zero-config usage

---

### 1.5 Run Snapshot Export / Import (JSONL)

**What**: Serialize all runs, steps, and checkpoints to newline-delimited
JSON and restore them into another instance. Enables backup/restore and
migration between storage backends without a full database adapter.

**Scope**:
- `POST /admin/export` streams JSONL to the client
- `POST /admin/import` accepts JSONL and rebuilds state
- Round-trip tested against both memory and SQLite adapters

---

### 1.6 Graceful Drain on SIGTERM

**What**: Wire the existing `/admin/drain` endpoint logic to OS signal
handling so `Ctrl+C` or container shutdown triggers a clean drain instead of
dropping in-flight work.

**Scope**:
- `tokio::signal::ctrl_c()` (and `SIGTERM` on Unix) calls the same drain path
- Configurable timeout via environment variable (default: 30s)
- HTTP server stops accepting new requests but completes active runs

---

### 1.7 Step-Level Idempotency Keys

**What**: Optional `idempotency_key` parameter on `ctx.step()`. If a retried
run reaches a step whose key was already completed successfully, return the
cached result instead of re-executing.

**Why**: Prevents double-firing external side effects (payments, emails,
API calls) when a workflow retries after partial failure.

**Scope**:
- Extend `ctx.step(name, opts?, fn?)` in TS SDK and Rust `Context::step`
- Store key → result mapping in the state store
- On replay, check mapping before invoking the handler
- Only cache `Ok` results; failed steps always retry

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

### 4.4 Structured Tracing Spans for Lifecycle Events

**What**: Emit `tracing` spans/events at every run lifecycle transition:
`triggered`, `step_started`, `step_completed`, `step_failed`, `retry_scheduled`,
`cancelled`, `completed`. Zero new dependencies — users get visibility with
any `tracing-subscriber`.

**Why**: Near-zero effort, massive perceived quality jump when someone runs
with `RUST_LOG=debug` and sees a clean trace immediately.

**Scope**:
- Instrument `Orchestrator` methods with `tracing::info!` / `tracing::warn!`
- Include `run_id`, `workflow_name`, `step_name`, and duration fields
- Document recommended subscriber setup in README

---

### 4.5 Run Timeline Endpoint

**What**: `GET /runs/:id/timeline` reshapes existing history data into a
human-readable timeline with durations, statuses, and ordering.

**Scope**:
- Response includes per-step start/end timestamps and elapsed duration
- Status icons (`✓`, `✗`, `⏳`) computed server-side for simple rendering
- Suitable for feeding a UI timeline component directly

### 4.6 Per-Run Live Stream (SSE)

**What**: `GET /runs/:id/stream` emits an SSE event on every lifecycle
transition for a specific run. Users can tail any running workflow with
`curl -N localhost:8080/runs/:id/stream`.

**Scope**:
- Leverage existing `BroadcastRealtimeBus` infrastructure
- Filter events by `run_id` before forwarding
- Include event type, step name, timestamp, and status payload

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
- Python SDK (`runstone-python`)
- Go SDK (`runstone-go`)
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

### 5.6 Public Test Utilities Crate

**What**: Extract inline test helpers (`TestClock`, `assert_step_ran`,
`mock_step`, `test_client`) into a documented, versioned companion crate
(e.g., `runstone-test`). Makes "how do I test workflows?" a one-liner
in the README.

**Scope**:
- New crate in workspace: `crates/test-utils/`
- Re-export from `src/application/testing.rs` for backward compatibility
- Add testing guide section to docs with copy-paste examples

---

### 5.7 `#[workflow]` Derive Macro

**What**: Proc-macro that generates the `Workflow` trait impl from a struct
definition, cutting boilerplate from ~20 lines to ~5 lines per workflow in
Rust. Major first-impression win for Rust-native users.

**Scope**:
- New proc-macro crate: `runstone-macros/`
- `#[workflow(name = "my_workflow")]` on a struct generates `Workflow` impl
- Input/output types inferred from associated type aliases
- Documented alongside the manual impl pattern in README

---

### 5.8 Project Scaffolding CLI

**What**: `cargo install runstone-cli && runstone init`
generates a working embedded example project with a sample workflow, Cargo
config, and README.

**Scope**:
- Binary crate: `crates/cli/`
- Subcommands: `init`, `list` (registered workflows), `trigger` (HTTP POST)
- Templates for embedded Rust, TypeScript worker, and HTTP-server setups

---

### 5.9 Interactive Demo Mode

**What**: `cargo run -p runstone -- --demo` seeds 2–3 sample workflows
(from `examples/embedded/`) with pre-populated run data so evaluators see
real content at `localhost:8080/runs` within seconds of cloning the repo.

**Scope**:
- Flag parsed in `bootstrap/env.rs`; seeds registry and store on startup
- Sample workflows: basic invoice, drip campaign, AI eval (already exist)
- Pre-trigger a few runs so the dashboard/timeline has data immediately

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

### 6.4 Human-in-the-Loop Approval Steps

**What**: `ctx.await_approval("manager-signoff", { timeout })` creates a
pending approval visible at `GET /runs/:id/pending`. A human approves or
rejects via `POST /runs/:id/approvals/:step_id`, unblocking or failing the
run.

**Why**: High demo value; differentiates from lightweight engines that lack
this primitive entirely.

**Scope**:
- New context method in both Rust `Context` and TS SDK
- Approval records stored with status `pending | approved | rejected | expired`
- Timeout expiry fails the run (or routes to dead-letter)
- List pending approvals across all runs: `GET /approvals?status=pending`

---

### 6.5 AI Agent Step Primitive

**What**: `ctx.ai_step("summarize", prompt_fn)` wraps an LLM API call with
automatic retry/backoff, token-cost logging, and optional response caching.

**Why**: Timely differentiator vs Temporal/AWS Step Functions. Positions the
engine as AI-workflow-friendly without coupling core to any LLM provider.

**Scope**:
- Context method available in Rust and TypeScript SDKs
- Configurable model/provider endpoint (user supplies credentials)
- Automatic exponential-backoff retry on transient failures (429, 5xx)
- Token cost logged per invocation via tracing span attributes
- Optional response caching keyed on prompt hash

---

### 6.6 Webhook Trigger Type

**What**: `POST /webhook/:workflow/:secret` triggers the named workflow with
the request body as input. Makes integrating GitHub, Stripe, Slack, etc.,
a one-step setup.

**Scope**:
- Auto-generate a secret per registered webhook; expose via admin endpoint
- Validate HMAC signature header if provider requires it (Stripe/GitHub style)
- Payload becomes workflow input; query params merged into input object
- Rate limiting per webhook secret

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
| 1.4 | SQLite StateStore | Small | Critical |
| 1.5 | Run snapshot export/import | Small | Medium |
| 1.6 | Graceful drain on SIGTERM | Small | High |
| 1.7 | Step-level idempotency keys | Medium | High |
| 4.4 | Structured tracing spans | Small | Critical |
| 4.5 | Run timeline endpoint | Small | Medium |
| 4.6 | Per-run live stream (SSE) | Small | Medium |
| 5.6 | Public test utilities crate | Small | High |
| 5.7 | `#[workflow]` derive macro | Medium | Medium |
| 5.8 | Project scaffolding CLI | Small | Low |
| 5.9 | Interactive demo mode | Small | Medium |
| 6.4 | Human-in-the-loop approvals | Medium | High |
| 6.5 | AI agent step primitive | Medium | Medium |
| 6.6 | Webhook trigger type | Small | High |

**Effort**: Small = days, Medium = 1–2 weeks, Large = 3+ weeks
**Priority**: Critical = blocks production use, High = strongly recommended before public deployment, Medium = quality-of-life, Low = nice to have
