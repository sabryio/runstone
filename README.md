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

**Engine (Rust, edition 2021):**

| Crate | Role |
|---|---|
| `domain` | Zero-I/O core: `Workflow`, `Context`, `Event`, `WorkflowError`, and the port traits (`StateStore`, `EventPublisher`/`EventSubscriber`, `Clock`, `WorkflowInvoker`) everything else depends on |
| `engine` | `Orchestrator` (dispatch, retry, timeout, concurrency, cancellation), `Registry` (workflow + event-subscription registration), `AdminClient`, `RemoteHub`/`RemoteWorkflow` |
| `adapter-memory` | In-memory `StateStore` + broadcast-based event bus — the current durability backend |
| `api-http` | Axum routes — thin translation between JSON and the `Orchestrator`, no business logic |
| `server` | Composition root: the only place concrete adapters are named; binds `0.0.0.0:8080` |
| `testing` | `TestClock`, `TestEngine` (`advance_time`, `assert_step_ran`, `mock_step`), `test_client()` |

Key dependencies: `axum` 0.7, `tokio` 1 (full), `serde`/`serde_json`, `thiserror`,
`chrono`, `uuid` 1.10 (pinned), `futures`, `async-trait`.

**TypeScript SDK** (`sdks/typescript`, package `@workflow-engine/client`):
`zod` for schema validation, TypeScript 5.5, ES2022/ESNext modules. No
runtime dependency beyond `zod` — `fetch` and `AbortController` are used
directly.

## Quick Start

### Prerequisites

- Rust 1.75+ (edition 2021 workspace)
- Node.js with `npm`, for the TypeScript SDK

### Run the engine

```bash
cargo run -p server
# workflow-engine listening on :8080
```

This starts the server with three workflows already registered:
`onboard_user`, `flaky_task` (Rust-native), and `send_invoice` (delegated to
a TS worker — see below). `user.signed_up` is subscribed to `onboard_user`.

```bash
curl http://localhost:8080/health
# {"status":"ok","workflows":["send_invoice","onboard_user","flaky_task"]}
```

### Build the TypeScript SDK

```bash
cd sdks/typescript
npm install
npm run build   # tsc -p tsconfig.json -> dist/
```

## Repository Structure

```
workflow-engine/
├── Cargo.toml                    # workspace root
├── crates/
│   ├── domain/src/                domain::{Workflow, Context, Event, ports, retry, error}
│   ├── engine/src/                Orchestrator, Registry, AdminClient, RemoteHub
│   ├── adapter-memory/src/        MemoryStateStore, MemoryEventBus
│   ├── api-http/src/routes.rs     all HTTP routes
│   ├── server/src/
│   │   ├── main.rs                composition root
│   │   ├── workflows/             OnboardUser, FlakyTask
│   │   └── tests/engine_test.rs   TestEngine integration tests
│   └── testing/src/               TestClock, TestEngine, test_client()
├── migrations/                    (reserved for the Postgres adapter — empty today)
└── sdks/typescript/
    ├── src/
    │   ├── workflow.ts            defineWorkflow, defineEvent, Context
    │   ├── client.ts               createWorkflowClient (trigger/publish/run/runs/cancel/retry/history)
    │   ├── worker.ts                createWorker (lease/execute/complete loop)
    │   ├── wire.ts                  types mirroring the exact JSON the Rust API emits
    │   └── errors.ts                WorkflowClientError, NonRetryableError
    └── examples/
        ├── trigger.ts              client-only usage against onboard_user
        └── worker-demo.ts          full TS worker executing send_invoice
```

## Architecture Overview

Hexagonal/ports-and-adapters, enforced by crate boundaries rather than
convention:

```
domain  (traits only, zero I/O)
  ▲            ▲
  │            │
engine    adapter-memory / (future) adapter-postgres
  ▲
  │
api-http  (Axum — translation only)
  ▲
  │
server    (composition root — the ONLY crate that names concrete adapters)
```

`engine` depends only on `domain`'s traits — it never imports `adapter-memory`
directly (the `testing` crate exists specifically so `engine` itself doesn't
have to: `testing` depends on both `engine` and `adapter-memory` to build the
in-process test double). `RemoteWorkflow` implements the same `ErasedWorkflow`
trait as any Rust-native workflow, so the `Orchestrator` dispatches to a
TS-executed workflow with zero special-casing (Liskov substitution in
practice, not just in the writeup).

## Usage — Rust

Define a workflow, register it, and it's reachable over HTTP:

```rust
// crates/server/src/workflows/onboard_user.rs
use domain::{Context, Workflow, WorkflowError};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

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
```

```rust
// crates/server/src/main.rs — composition root
let mut registry = Registry::new();
registry.register(OnboardUser);
registry.subscribe("user.signed_up", "onboard_user", |payload| payload);

let store = MemoryStateStore::new();
let bus = MemoryEventBus::new();
let orchestrator = Orchestrator::new(registry, store, bus.clone(), bus);
let app = api_http::router(orchestrator, RemoteHub::new());
```

### Testing a workflow (no HTTP, no real clock)

```rust
use testing::test_client;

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

// Mirrors crates/server/src/workflows/onboard_user.rs — name + schemas must match.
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
npx tsc examples/worker-demo.ts --outDir examples-dist \
  --module ESNext --target ES2022 --moduleResolution Bundler --esModuleInterop --skipLibCheck
node examples-dist/worker-demo.js
```

## API Endpoints

All routes are defined in `crates/api-http/src/routes.rs`:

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
cargo test --workspace
```

`crates/server/tests/engine_test.rs` exercises the test harness directly:
`test_clock_fast_forwards_ctx_sleep` proves a simulated 3600-second
`ctx.sleep` resolves in well under a second of real time, and
`test_mock_step_intercepts_execution` proves `mock_step` actually replaces a
step's real return value rather than being silently ignored.

## Current Limitations

- **Durability**: `adapter-memory` is the only `StateStore` implementation —
  restarting the server loses all run state. `migrations/` is reserved for
  the planned Postgres adapter but is currently empty.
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
