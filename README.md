# Workflow Engine

A durable workflow engine with a Rust core and a network API, built to combine
Inngest's event-driven fan-out with Trigger.dev's direct-invocation model as
one first-class surface — triggered and consumed from any language over HTTP,
with a Rust-native workflow author experience and a TypeScript SDK (client +
worker) available today.

## Features

- **Checkpointed steps** — `ctx.step(name, fn)` caches successful results; a
  crashed or retried run replays completed steps instead of re-executing them.
- **Two trigger models, one code path** — `POST /trigger/:workflow` (call by
  name, Trigger.dev-style) and `POST /publish/:event` (fan-out to subscribed
  workflows, Inngest-style) both resolve to the same `Orchestrator::trigger`.
- **Event subscriptions** — register a workflow to auto-run whenever a named
  event is published, with a mapping function from event payload to workflow
  input (`Registry::subscribe`).
- **Retries with backoff** — configurable `max_attempts`, fixed/exponential
  backoff, and a per-workflow `retry_on(&WorkflowError) -> bool` override.
- **Timeouts & concurrency limits** — enforced per workflow via
  `WorkflowConfig`.
- **`ctx.parallel`** — fan out several steps concurrently; `FailFast` policy
  drops still-pending futures on the first error (real cancellation, not just
  an ignored later result).
- **Scheduling** — `POST /schedule/:workflow` runs a workflow at a future
  time without holding the caller's connection open.
- **Admin operations** — pause/resume a workflow, drain the engine for
  graceful shutdown, inspect and requeue dead-lettered (failed) runs.
- **Remote/TS-executed workflows** — a workflow can have *no* Rust handler at
  all: workers register dynamically on connect via `POST /internal/workers` and
  the engine routes runs to them automatically via long-poll lease/complete.
- **TS step checkpointing** — `ctx.step()` in the TypeScript worker persists
  results to the server; worker restarts resume from the last checkpointed step.
- **`ctx.waitForEvent`** — mid-workflow event suspension with correlation ID
  scoping; publish with `correlation_id` to route events to the right waiter.
- **In-process test harness** — `orchestrator::test::test_client` gives you a full
  `Orchestrator` backed by a virtual clock (`advance_time` fast-forwards
  `ctx.sleep` instantly) plus `assert_step_ran` / `mock_step`.

## Tech Stack

**Core Library (Rust, edition 2021):**

Single `workflow-engine` crate containing:
- **Workflow & Context API** - `Workflow` trait, `Context` for step execution, checkpointing
- **Orchestrator** - Dispatch, retry, timeout, concurrency control, cancellation
- **Registry** - Dynamic workflow registration (workers register on connect)
- **Admin Client** - Pause/resume workflows, drain engine, dead-letter management
- **Remote workflows** - `RemoteHub` for language-agnostic worker coordination
- **Built-in adapters** - `MemoryStateStore`, `MemoryEventBus` (in-memory durability)
- **Test utilities** - `TestClock`, `TestEngine` with `advance_time`, `assert_step_ran`, `mock_step`

Key dependencies: `tokio` 1 (full), `serde`/`serde_json`, `thiserror`, `chrono`, `uuid` 1.10 (pinned), `futures`, `async-trait`, `tokio-stream`

**HTTP Example** (`examples/http-server`):
- Axum 0.7 server exposing the engine over HTTP using Clean Architecture
- **bootstrap/** - Config loading & logging setup
- **composition/** - Dependency graph construction  
- **dto/** - Type-safe HTTP contracts
- **handlers/** - Request handlers grouped by feature area (workflow, run, worker, admin, health, event, realtime)
- **server.rs** - Pure router assembly
- **Not required** — the core library can be embedded in-process without HTTP

**TypeScript SDK** (`sdks/typescript`, package `@workflow-engine/client`):
`zod` for schema validation, TypeScript 5.5+, ES2022/ESNext modules. No
runtime dependency beyond `zod` — `fetch` and `AbortController` used directly.

## Quick Start

### Prerequisites

- Rust 1.75+ (edition 2021)
- Bun (or Node.js) for the TypeScript SDK

### Run the HTTP example

```bash
cargo run -p http-server
# workflow-engine listening on :8080
# Registry starts empty — workflows register when workers connect
```

```bash
curl http://localhost:8080/health
# {"status":"ok","workflows":[]}   ← empty until a worker connects

# In another terminal, start a worker:
bun sdks/typescript/examples/worker-demo.ts

# Now health shows registered workflows:
curl http://localhost:8080/health
# {"status":"ok","workflows":["send_invoice","process_refund"]}
```

### Build the TypeScript SDK

```bash
cd sdks/typescript
bun install
bun run build   # compiles to dist/
```

## Repository Structure

```
workflow-engine/
├── Cargo.toml                    # workspace root + library package
├── src/                          # Core workflow-engine library (Clean Architecture layers)
│   ├── lib.rs                    # Public API exports
│   ├── domain/                   # Pure business logic
│   │   ├── mod.rs
│   │   ├── workflow.rs           # Workflow trait, ErasedWorkflow
│   │   ├── context.rs            # Context API (step, sleep, waitForEvent, publish)
│   │   ├── event.rs              # Event trait
│   │   ├── realtime.rs           # RealtimeContext (domain API wrapper)
│   │   └── types/                # Domain value objects
│   │       ├── mod.rs
│   │       ├── ids.rs            # RunId
│   │       ├── run.rs            # RunSnapshot, RunStatus, StepRecord, etc.
│   │       ├── error.rs          # WorkflowError
│   │       └── retry.rs          # RetryPolicy, WorkflowConfig, BackoffStrategy
│   ├── ports/                    # Trait abstractions (DIP)
│   │   ├── mod.rs
│   │   └── traits.rs             # StateStore, Clock, EventPublisher, EventSubscriber,
│   │                             # RealtimeBus, WorkflowInvoker
│   ├── adapters/                 # Infrastructure implementations
│   │   ├── mod.rs
│   │   └── memory/               # Built-in memory adapters
│   │       ├── mod.rs
│   │       ├── state.rs          # MemoryStateStore
│   │       ├── event_bus.rs      # MemoryEventBus
│   │       ├── clock.rs          # RealClock, TestClock
│   │       └── realtime.rs       # BroadcastRealtimeBus
│   └── application/              # Use case orchestration
│       ├── mod.rs
│       ├── orchestrator.rs       # Orchestrator + test utilities
│       ├── registry.rs           # Dynamic workflow registration
│       ├── admin.rs              # AdminClient (pause/resume/drain)
│       ├── remote.rs             # RemoteHub for worker coordination
│       └── remote_workflow.rs    # RemoteWorkflow implementation
├── examples/
│   └── http-server/              # HTTP API example (optional) — Clean Architecture
│       ├── src/
│       │   ├── bootstrap/        # Configuration & logging initialization
│       │   ├── composition/      # Dependency wiring
│       │   ├── dto/              # Data Transfer Objects (HTTP contracts)
│       │   ├── handlers/         # HTTP request handlers (transport layer)
│       │   ├── server.rs         # Router assembly
│       │   └── main.rs           # Entry point
├── migrations/                   # Reserved for Postgres adapter (empty)
└── sdks/typescript/
    ├── src/
    │   ├── workflow.ts           # defineWorkflow, defineEvent, Context interface
    │   ├── client.ts             # createWorkflowClient
    │   ├── worker.ts             # createWorker (register, lease, checkpoint, complete)
    │   ├── wire.ts               # JSON types matching Rust API
    │   └── errors.ts             # WorkflowClientError, NonRetryableError
    └── examples/
        ├── trigger.ts            # Client-only usage
        └── worker-demo.ts        # Full worker with checkpointing
```

## How It Works

The Rust server starts empty — no workflow definitions in Rust code. Workers connect and announce their capabilities; the engine registers them automatically.

```
TypeScript worker            Rust engine
─────────────────            ───────────
worker.start()
  POST /internal/workers  →  register send_invoice, process_refund
  GET /internal/lease/…   →  long-poll for next run

client.trigger(sendInvoice)
                          →  engine creates run, enqueues to worker
  GET /internal/lease/…   ←  leases the run
  GET /runs/:id/history   →  pre-fetch step cache (checkpointing)
  executes handler
    ctx.step()            →  POST /runs/:id/steps  (checkpoint each step)
    ctx.waitForEvent()    →  GET /internal/events/:name?correlation_id=…
  POST /internal/complete →  engine marks run completed

worker.stop()
  DELETE /internal/workers/:id  →  engine unregisters workflows
```

Workers written in any language can participate — as long as they implement the lease/complete HTTP protocol.

## Usage — Rust

### Embedded (no HTTP)

The engine can run entirely in-process — no HTTP server needed:

```rust
use workflow_engine::{
    Context, Workflow, WorkflowError, Registry, Orchestrator,
    BroadcastRealtimeBus,
    memory::{MemoryStateStore, MemoryEventBus},
};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessInput { pub order_id: String }

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessOutput { pub status: String }

pub struct ProcessOrder;

impl Workflow for ProcessOrder {
    const NAME: &'static str = "process_order";
    type Input = ProcessInput;
    type Output = ProcessOutput;

    fn run(&self, ctx: Context, input: Self::Input)
        -> BoxFuture<'static, Result<Self::Output, WorkflowError>>
    {
        Box::pin(async move {
            ctx.step("validate", || async { Ok(()) }).await?;
            ctx.step("charge", || async { Ok(()) }).await?;
            Ok(ProcessOutput { status: "fulfilled".into() })
        })
    }
}

// No HTTP needed — use directly in-process
let mut registry = Registry::new();
registry.register(ProcessOrder);

let store = MemoryStateStore::new();
let bus = MemoryEventBus::new();
let orchestrator = Orchestrator::new(
    registry,
    store,
    bus.clone(),
    bus,
    Arc::new(BroadcastRealtimeBus::new()),
);

let run_id = orchestrator
    .trigger("process_order", serde_json::json!({ "order_id": "o123" }))
    .await
    .unwrap();
```

### Testing a workflow (with virtual time)

```rust
use workflow_engine::application::orchestrator::test::test_client;

#[tokio::test]
async fn order_is_fulfilled() {
    let mut registry = Registry::new();
    registry.register(ProcessOrder);
    let (orchestrator, test_engine) = test_client(registry);

    let run_id = orchestrator
        .trigger("process_order", serde_json::json!({ "order_id": "o1" }))
        .await
        .unwrap();

    test_engine.assert_step_ran(run_id, "validate").await;
    test_engine.assert_step_ran(run_id, "charge").await;
}
```

## Usage — TypeScript

### Define and run workflows entirely in TypeScript

The Rust server starts empty. Workers register their workflows on connect — no
Rust code needed to add new workflows:

```typescript
import { createWorkflowClient, createWorker, defineWorkflow } from "@workflow-engine/client";
import { z } from "zod";

const paymentReceived = defineEvent(
  "payment.received",
  z.object({ invoice_id: z.string(), transaction_id: z.string() }),
);

const sendInvoice = defineWorkflow({
  name: "send_invoice",
  input: z.object({ customer: z.string(), amount: z.number() }),
  output: z.object({ invoice_id: z.string(), sent_to: z.string() }),
  handler: async (ctx, input) => {
    ctx.log(`invoicing ${input.customer} for ${input.amount}`);

    // Steps are checkpointed — worker restarts resume here, not from the top
    const invoiceId = await ctx.step("create-invoice", async () => `inv_${Date.now()}`);
    await ctx.step("send-email", async () => {
      ctx.log(`emailing invoice ${invoiceId} to ${input.customer}`);
    });

    // Suspend until payment arrives — correlation_id scopes it to this run
    const paid = await ctx.waitForEvent(paymentReceived, {
      correlationId: invoiceId,
      timeoutMs: 60_000,
    });
    ctx.log(`payment confirmed: ${paid.transaction_id}`);

    return { invoice_id: invoiceId, sent_to: input.customer };
  },
});

// Worker auto-registers send_invoice with the engine on start()
const worker = createWorker({ url: "http://localhost:8080", workflows: [sendInvoice] });
await worker.start();

// Client triggers — fully typed, no stubs, no throwing placeholders
const client = createWorkflowClient({ url: "http://localhost:8080" });
const run = await client.trigger(sendInvoice, { customer: "Acme Pharmacy", amount: 249.5 });

// Later, publish the correlated event to resume the suspended workflow
await client.publish(paymentReceived, { invoice_id: "inv_...", transaction_id: "txn_456" }, {
  correlationId: "inv_...",
});

const result = await run.wait({ timeoutMs: 70_000 });
// result: { invoice_id: "inv_...", sent_to: "Acme Pharmacy" }

await worker.stop(); // unregisters from engine
```

### Client-only usage (trigger without running a worker)

When you only need to trigger or query workflows registered by another process,
omit the handler — no stub needed:

```typescript
// Schema-only definition — for typed trigger() calls only
const sendInvoice = defineWorkflow({
  name: "send_invoice",
  input: z.object({ customer: z.string(), amount: z.number() }),
  output: z.object({ invoice_id: z.string(), sent_to: z.string() }),
});

const client = createWorkflowClient({ url: "http://localhost:8080" });
const run = await client.trigger(sendInvoice, { customer: "Acme Pharmacy", amount: 249.5 });
const result = await run.wait({ timeoutMs: 5_000 });
```

Run the full example:

```bash
cd sdks/typescript
bun examples/worker-demo.ts   # worker + client in one process
bun examples/trigger.ts       # client-only (requires worker already running)
```

## API Endpoints

All routes are defined in `examples/http-server/src/routes.rs`:

| Method | Path | Purpose |
|---|---|---|
| POST | `/trigger/:workflow` | Trigger a run (`idempotency_key` optional in body) |
| POST | `/schedule/:workflow` | Trigger at a future `at` timestamp |
| POST | `/publish/:event` | Publish an event (`correlation_id` optional, fans out to subscribed workflows) |
| GET | `/runs` | List runs (`?workflow=&limit=`) |
| GET | `/runs/:id` | Run status + output/error |
| GET | `/runs/:id/history` | Step-by-step execution trace |
| POST | `/runs/:id/steps` | Checkpoint a step result from a remote worker |
| POST | `/runs/:id/cancel` | Abort a running run |
| POST | `/runs/:id/retry` | Re-run from the last checkpointed step |
| GET | `/health` | Engine status + registered workflow names |
| GET | `/metrics` | Run counts by status |
| POST | `/internal/workers` | Register worker + announce workflow names |
| DELETE | `/internal/workers/:id` | Unregister worker on graceful shutdown |
| GET | `/internal/lease/:workflow` | Long-poll for the next pending remote-workflow run |
| POST | `/internal/complete/:run_id` | Post a remote worker's result back |
| GET | `/internal/events/:name` | Long-poll for a correlated event (`?correlation_id=&timeout_ms=`) |

**Routing**: See `examples/http-server/src/server.rs` for router assembly. Handlers organized by feature area in `src/handlers/` (workflow, run, worker, admin, health, event, realtime).

## Testing

```bash
cargo test --lib          # Run library tests with TestClock
cargo test --workspace    # Run all tests including http-server example
```

Tests use `TestClock` for instant virtual time progression. A simulated 3600-second
`ctx.sleep` completes in milliseconds, and `mock_step` allows pre-seeding step
results for testing retry/failure scenarios.

## Current Limitations

- **Durability**: `memory::MemoryStateStore` is the built-in storage adapter —
  restarting the process loses all run state. `migrations/` is reserved for
  a future Postgres adapter but is currently empty. For production persistence,
  implement the `StateStore` trait with your own database adapter.
- **`ctx.sleep()` persistence**: TS worker sleep is in-process only. A worker
  restart mid-sleep re-executes from the start of the sleep rather than resuming.
- **`ctx.waitForEvent` ordering**: events must be published **after** `waitForEvent`
  is called — past events are not replayed. Design workflows to set up the wait
  before triggering the action that produces the event.
- **`ctx.parallel`'s `FailFast`** cancels pending Rust futures correctly, but
  a `RemoteWorkflow` run cancelled mid-flight does not currently signal the
  TS worker executing it to stop.
