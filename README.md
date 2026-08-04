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
  all: `RemoteWorkflow` delegates execution to an external worker (the
  TypeScript worker runtime included in this repo) via long-poll lease/complete.
- **In-process test harness** — `testing::test_client` gives you a full
  `Orchestrator` backed by a virtual clock (`advance_time` fast-forwards
  `ctx.sleep` instantly) plus `assert_step_ran` / `mock_step`.

## Tech Stack

**Core Library (Rust, edition 2021):**

Single `workflow-engine` crate containing:
- **Workflow & Context API** - `Workflow` trait, `Context` for step execution, checkpointing
- **Orchestrator** - Dispatch, retry, timeout, concurrency control, cancellation
- **Registry** - Workflow and event subscription registration
- **Admin Client** - Pause/resume workflows, drain engine, dead-letter management
- **Remote workflows** - `RemoteHub`/`RemoteWorkflow` for TypeScript-executed workflows
- **Built-in adapters** - `MemoryStateStore`, `MemoryEventBus` (in-memory durability)
- **Test utilities** - `TestClock`, `TestEngine` with `advance_time`, `assert_step_ran`, `mock_step`

Key dependencies: `tokio` 1 (full), `serde`/`serde_json`, `thiserror`, `chrono`, `uuid` 1.10 (pinned), `futures`, `async-trait`, `tokio-stream`

**HTTP Example** (`examples/http-server`):
- Axum 0.7 routes showing one way to expose the engine over HTTP
- Example workflows: `OnboardUser`, `FlakyTask`
- **Not required** - the core library can be embedded in-process without HTTP

**TypeScript SDK** (`sdks/typescript`, package `@workflow-engine/client`):
`zod` for schema validation, TypeScript 5.5+, ES2022/ESNext modules. No
runtime dependency beyond `zod` — `fetch` and `AbortController` are used
directly.

## Quick Start

### Prerequisites

- Rust 1.75+ (edition 2021)
- Bun (or Node.js) for the TypeScript SDK

### Run the HTTP example

```bash
cargo run --bin http-server
# workflow-engine listening on :8080
```

This starts the HTTP example server with three workflows: `onboard_user`,
`flaky_task` (Rust-native), and `send_invoice` (delegated to a TS worker).
`user.signed_up` event is subscribed to `onboard_user`.

```bash
curl http://localhost:8080/health
# {"status":"ok","workflows":["send_invoice","onboard_user","flaky_task"]}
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
├── src/                          # Core workflow-engine library
│   ├── lib.rs                    # Public API exports
│   ├── workflow.rs               # Workflow trait, ErasedWorkflow
│   ├── context.rs                # Context API for step execution
│   ├── orchestrator.rs           # Orchestrator + test utilities
│   ├── registry.rs               # Registry for workflow registration
│   ├── admin.rs                  # AdminClient for pause/resume/drain
│   ├── remote.rs                 # RemoteHub for TS worker coordination
│   ├── remote_workflow.rs        # RemoteWorkflow implementation
│   ├── ports.rs                  # Trait definitions (StateStore, Clock, etc.)
│   ├── memory.rs                 # Built-in MemoryStateStore, MemoryEventBus, TestClock
│   ├── error.rs                  # WorkflowError types
│   ├── run.rs                    # RunStatus, RunSnapshot, etc.
│   └── ...                       # Other core modules
├── examples/
│   └── http-server/              # HTTP API example (optional)
│       ├── src/
│       │   ├── main.rs           # Axum server on :8080
│       │   ├── routes.rs         # All HTTP endpoints
│       │   └── workflows/        # Example: OnboardUser, FlakyTask
│       └── Cargo.toml
├── migrations/                   # Reserved for Postgres adapter (empty)
└── sdks/typescript/
    ├── src/
    │   ├── workflow.ts           # defineWorkflow, defineEvent, Context
    │   ├── client.ts             # createWorkflowClient
    │   ├── worker.ts             # createWorker (lease/execute loop)
    │   ├── wire.ts               # JSON types matching Rust API
    │   └── errors.ts             # WorkflowClientError, NonRetryableError
    └── examples/
        ├── trigger.ts            # Client usage
        └── worker-demo.ts        # Full TS worker
```

## Architecture Overview

Single-crate library design with clean separation of concerns:

```
workflow-engine (library crate)
├── Workflow trait + Context API
├── Orchestrator (core engine logic)
├── Built-in adapters (MemoryStateStore, MemoryEventBus)
├── Port traits (StateStore, Clock, EventPublisher, etc.)
└── Test utilities (TestClock, TestEngine)

examples/http-server (optional)
└── Axum routes exposing the engine over HTTP
```

**Key design principle**: The core `workflow-engine` library has **zero HTTP dependencies**. 
HTTP is just one example adapter. You can:
- Embed the orchestrator in-process (see test examples below)
- Build a CLI tool
- Expose via gRPC
- Trigger from message queues (Kafka, RabbitMQ)
- Deploy as AWS Lambda functions

The `memory` module provides built-in `MemoryStateStore` and `MemoryEventBus` 
implementations. For production with persistent storage, implement the `StateStore` 
and `EventPublisher`/`EventSubscriber` traits with your own Postgres/Redis adapters.

## Usage — Rust

### Embedded (no HTTP)

Define a workflow and use the orchestrator in-process:

```rust
use workflow_engine::{
    Context, Workflow, WorkflowError, Registry, Orchestrator,
    memory::{MemoryStateStore, MemoryEventBus},
};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Serialize, Deserialize)]
pub struct OnboardUserInput { pub user_id: String }

#[derive(Debug, Serialize, Deserialize)]
pub struct OnboardUserOutput { pub profile_id: String }

pub struct OnboardUser;

impl Workflow for OnboardUser {
    const NAME: &'static str = "onboard_user";
    type Input = OnboardUserInput;
    type Output = OnboardUserOutput;

    fn run(&self, ctx: Context, input: Self::Input)
        -> BoxFuture<'static, Result<Self::Output, WorkflowError>>
    {
        Box::pin(async move {
            let profile_id: String = ctx
                .step("create-profile", || async {
                    Ok(format!("profile_{}", input.user_id))
                })
                .await?;

            ctx.step("send-welcome-email", || async {
                ctx.log("would send welcome email");
                Ok::<(), WorkflowError>(())
            })
            .await?;

            Ok(OnboardUserOutput { profile_id })
        })
    }
}

// Wire up the engine (no HTTP needed)
let mut registry = Registry::new();
registry.register(OnboardUser);
registry.subscribe("user.signed_up", "onboard_user", |payload| payload);

let store = MemoryStateStore::new();
let bus = MemoryEventBus::new();
let orchestrator = Arc::new(Orchestrator::new(registry, store, bus.clone(), bus));

// Trigger directly (no HTTP request)
let run_id = orchestrator
    .trigger("onboard_user", serde_json::json!({ "user_id": "u1" }))
    .await
    .unwrap();
```

### Testing a workflow (with virtual time)

```rust
use workflow_engine::orchestrator::test::test_client;

#[tokio::test]
async fn onboarding_completes() {
    let mut registry = Registry::new();
    registry.register(OnboardUser);
    let (orchestrator, test_engine) = test_client(registry);

    let run_id = orchestrator
        .trigger("onboard_user", serde_json::json!({ "user_id": "u1" }))
        .await
        .unwrap();

    test_engine.assert_step_ran(run_id, "create-profile").await;
}
```

## Usage — TypeScript

### Trigger and wait on a Rust-executed workflow

```typescript
import { createWorkflowClient, defineWorkflow, defineEvent } from "@workflow-engine/client";
import { z } from "zod";

// Mirrors examples/http-server/src/workflows/onboard_user.rs — name + schemas must match.
const onboardUser = defineWorkflow({
  name: "onboard_user",
  input: z.object({ user_id: z.string() }),
  output: z.object({ profile_id: z.string() }),
  handler: async () => { throw new Error("executed by the Rust engine, not this SDK"); },
});

const userSignedUp = defineEvent("user.signed_up", z.object({ user_id: z.string() }));

const client = createWorkflowClient({ url: "http://localhost:8080" });

const run = await client.trigger(onboardUser, { user_id: "u_ts_456" });
const result = await run.wait({ timeoutMs: 5000 }); // typed: { profile_id: string }

await client.publish(userSignedUp, { user_id: "u_ts_456" }); // fans out to onboard_user
```

### Run a workflow entirely in TypeScript

`send_invoice` has **no Rust handler** — it's registered as a `RemoteWorkflow`
in `main.rs` and executed by whichever process polls for it:

```typescript
import { createWorkflowClient, createWorker, defineWorkflow } from "@workflow-engine/client";
import { z } from "zod";

const sendInvoice = defineWorkflow({
  name: "send_invoice",
  input: z.object({ customer: z.string(), amount: z.number() }),
  output: z.object({ invoice_id: z.string(), sent_to: z.string() }),
  handler: async (ctx, input) => {
    const invoiceId = await ctx.step("create-invoice", async () => `inv_${Date.now()}`);
    await ctx.step("send-email", async () => ctx.log(`emailing ${input.customer}`));
    return { invoice_id: invoiceId, sent_to: input.customer };
  },
});

const client = createWorkflowClient({ url: "http://localhost:8080" });
const worker = createWorker({ url: "http://localhost:8080", workflows: [sendInvoice] });
worker.start();

const run = await client.trigger(sendInvoice, { customer: "Acme Pharmacy", amount: 249.5 });
const result = await run.wait({ timeoutMs: 10000 }); // executed by the TS worker above

await worker.stop(); // aborts the in-flight long-poll immediately, doesn't wait it out
```

Run either example directly:

```bash
cd sdks/typescript
bunx tsc examples/worker-demo.ts --outDir examples-dist \
  --module ESNext --target ES2022 --moduleResolution Bundler --esModuleInterop --skipLibCheck
bun examples-dist/worker-demo.js
```

## API Endpoints

All routes are defined in `examples/http-server/src/routes.rs`:

| Method | Path | Purpose |
|---|---|---|
| POST | `/trigger/:workflow` | Trigger a run (`idempotency_key` optional in body) |
| POST | `/schedule/:workflow` | Trigger at a future `at` timestamp |
| POST | `/publish/:event` | Publish an event; fans out to subscribed workflows |
| GET | `/runs` | List runs (`?workflow=&limit=`) |
| GET | `/runs/:id` | Run status + output/error |
| GET | `/runs/:id/history` | Step-by-step execution trace |
| POST | `/runs/:id/cancel` | Abort a running run |
| POST | `/runs/:id/retry` | Re-run from the last checkpointed step |
| GET | `/health` | Engine status + registered workflow names |
| GET | `/metrics` | Run counts by status |
| GET | `/internal/lease/:workflow` | Long-poll for the next pending remote-workflow run |
| POST | `/internal/complete/:run_id` | Post a remote worker's result back (`{"ok":{"output":...}}` \| `{"err":{"error":...}}`) |
| POST | `/admin/pause/:workflow` | Reject new triggers for a workflow |
| POST | `/admin/resume/:workflow` | Undo pause |
| POST | `/admin/drain` | Reject all new triggers, wait for in-flight runs (`{"timeout_ms": N}`) |
| GET | `/admin/dead-letters/:workflow` | List failed runs for a workflow |
| POST | `/admin/dead-letters/:id/requeue` | Retry a dead-lettered run |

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
- **TS step checkpointing**: the `Context` passed into a TS worker's
  `handler` does not persist step results through the server's `StateStore`
  — `ctx.step` runs the function inline. A worker restart mid-run re-executes
  from the top rather than resuming from a cached step. Rust-native workflows
  don't have this limitation.
- **`ctx.waitForEvent`** in the TS worker runtime is not implemented yet
  (throws if called).
- **`ctx.parallel`'s `FailFast`** cancels pending Rust futures correctly, but
  a `RemoteWorkflow` run cancelled mid-flight does not currently signal the
  TS worker executing it to stop.
