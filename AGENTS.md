# Workflow Engine

A durable workflow engine with a Rust core and network API. Combines event-driven fan-out with direct invocation as one unified surface.

## Architecture

Hexagonal/ports-and-adapters enforced by crate boundaries:

```
domain (zero I/O, traits only)
  ↑
  │
engine ← testing
  ↑
  │
api-http (HTTP adapter - optional)
  ↑
  │
server (HTTP composition root - one reference implementation)
```

**Key Point**: The core engine (`domain` + `engine`) has NO HTTP dependencies and can be embedded directly in any Rust application. `api-http` and `server` are **one reference implementation** showing HTTP usage, but you can use the orchestrator in-process (like tests do) or build other adapters (CLI, gRPC, message queue, Lambda, etc.).

### Workspace Structure

6 crates in `crates/`:

- **domain** - Core types (`Workflow`, `Context`, `Event`) and port traits (`StateStore`, `EventPublisher`, `Clock`, `WorkflowInvoker`). Zero I/O, no HTTP dependencies.
- **engine** - `Orchestrator`, `Registry`, `AdminClient`, `RemoteHub`/`RemoteWorkflow`. No HTTP dependencies - can be embedded in any Rust app.
- **adapter-memory** - In-memory `StateStore` + broadcast event bus (only current durability backend)
- **api-http** - Axum routes, thin JSON translation layer. **Optional HTTP adapter** - one way to expose the engine.
- **server** - **Reference implementation** showing HTTP usage. Composition root that wires concrete adapters. Not required to use the engine.
- **testing** - `TestClock`, `TestEngine`, in-process test harness (proves engine works without HTTP)

**TypeScript SDK** at `sdks/typescript/` - Client + worker runtime, package name `@workflow-engine/client`

## Setup

### Prerequisites

- Rust 1.75+ (edition 2021)
- Bun for TypeScript SDK

### First Time Setup

```bash
# Install Rust dependencies (from workspace root)
cargo build

# Build TypeScript SDK
cd sdks/typescript
bun install
bun run build
```

## Development Commands

### Rust Engine (HTTP Reference Implementation)

```bash
# Run the HTTP server (from workspace root)
cargo run -p server
# Listens on http://localhost:8080

# Check health endpoint
curl http://localhost:8080/health

# Run all tests
cargo test --workspace

# Run specific crate tests
cargo test -p domain
cargo test -p engine
cargo test -p server

# Build all crates
cargo build --workspace

# Build release
cargo build --workspace --release

# Check for compile errors without building
cargo check --workspace

# Format code
cargo fmt --all

# Run clippy
cargo clippy --workspace
```

### TypeScript SDK

```bash
cd sdks/typescript

# Install dependencies
bun install

# Build (compiles to dist/)
bun run build

# Run tests
bun test

# Run example: trigger workflow
bunx tsc examples/trigger.ts --outDir examples-dist \
  --module ESNext --target ES2022 --moduleResolution Bundler \
  --esModuleInterop --skipLibCheck
bun examples-dist/trigger.js

# Run example: TS worker executing send_invoice
bunx tsc examples/worker-demo.ts --outDir examples-dist \
  --module ESNext --target ES2022 --moduleResolution Bundler \
  --esModuleInterop --skipLibCheck
bun examples-dist/worker-demo.js
```

## Testing Strategy

### Rust Tests

- **Unit tests**: Inline with implementation (`#[cfg(test)] mod tests`)
- **Integration tests**: `crates/server/tests/engine_test.rs`
- **Test harness**: Use `testing::test_client()` for in-process testing with virtual clock
- All tests must pass before merging: `cargo test --workspace`

### Key Test Utilities

```rust
use testing::test_client;

let (orchestrator, test_engine) = test_client(registry);
test_engine.advance_time(Duration::from_secs(3600)); // instant fast-forward
test_engine.assert_step_ran(run_id, "step-name").await;
test_engine.mock_step(run_id, "step-name", value).await;
```

### TypeScript Tests

- Run with `bun test` from `sdks/typescript/`
- Tests compile to `dist/*.test.js` and run with Bun's test runner

## Code Conventions

### Rust

- **Edition**: 2021
- **Style**: `cargo fmt` (rustfmt defaults)
- **Linting**: `cargo clippy --workspace`
- **Error handling**: Use `thiserror` for domain errors, `WorkflowError` for workflow failures
- **Async**: `tokio` with `async-trait` for trait methods returning futures
- **Serialization**: `serde` with `derive` feature
- **Dependencies**: Defined in workspace `Cargo.toml`, pinned versions:
  - `uuid = "=1.10.0"` (exact version)
  - `getrandom = "=0.2.15"` (exact version)

### TypeScript

- **Target**: ES2022
- **Module**: ESNext with Bundler resolution
- **Strict mode**: Enabled
- **Additional checks**: `noUncheckedIndexedAccess`, `exactOptionalPropertyTypes`
- **Schema validation**: Use `zod` for all input/output schemas
- **No runtime deps beyond zod**: Use native `fetch` and `AbortController` (Bun provides these natively)

## Workflow Implementation

### Using the Engine In-Process (No HTTP)

The engine can be embedded directly in any Rust application:

```rust
use adapter_memory::{MemoryEventBus, MemoryStateStore};
use engine::{Orchestrator, Registry};
use std::sync::Arc;

// Register workflows
let mut registry = Registry::new();
registry.register(MyWorkflow);

// Wire up adapters (no HTTP needed)
let store = MemoryStateStore::new();
let bus = MemoryEventBus::new();
let orchestrator = Arc::new(Orchestrator::new(registry, store, bus.clone(), bus));

// Trigger directly (no HTTP request)
let run_id = orchestrator.trigger("my_workflow", input).await?;

// Poll for completion
let snapshot = orchestrator.get_run(run_id).await?;
```

This is exactly how tests work - see `crates/server/tests/engine_test.rs` and `testing::test_client()`.

### Rust Workflow Pattern

```rust
use domain::{Context, Workflow, WorkflowError};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct MyInput { /* fields */ }

#[derive(Debug, Serialize, Deserialize)]
pub struct MyOutput { /* fields */ }

pub struct MyWorkflow;

impl Workflow for MyWorkflow {
    const NAME: &'static str = "my_workflow";
    type Input = MyInput;
    type Output = MyOutput;

    fn run(&self, ctx: Context, input: Self::Input)
        -> BoxFuture<'static, Result<Self::Output, WorkflowError>>
    {
        Box::pin(async move {
            let result = ctx.step("step-name", || async {
                // step implementation
                Ok(value)
            }).await?;
            
            Ok(MyOutput { /* ... */ })
        })
    }
}
```

### Registration Pattern (in `server/src/main.rs` for HTTP, or your own composition root)

```rust
let mut registry = Registry::new();
registry.register(MyWorkflow);

// Event subscription (fan-out)
registry.subscribe("event.name", "my_workflow", |payload| payload);

// Remote workflow (TS-executed)
registry.register(RemoteWorkflow::new("ts_workflow", remote_hub.clone()));
```

**Note**: You don't need to use `server/src/main.rs` - it's just a reference implementation showing HTTP usage. Create your own composition root for CLI, gRPC, message queue, or in-process usage.

### TypeScript Workflow Pattern

```typescript
import { defineWorkflow } from "@workflow-engine/client";
import { z } from "zod";

const myWorkflow = defineWorkflow({
  name: "my_workflow",
  input: z.object({ /* schema */ }),
  output: z.object({ /* schema */ }),
  handler: async (ctx, input) => {
    const result = await ctx.step("step-name", async () => {
      // step implementation
      return value;
    });
    
    return { /* output */ };
  },
});
```

## API Surface

**Note**: This section describes the HTTP API provided by `api-http` + `server`. If you're using the engine in-process, call `Orchestrator` methods directly instead (see "Using the Engine In-Process" above).

All HTTP routes in `crates/api-http/src/routes.rs`:

### Workflow Execution

- `POST /trigger/:workflow` - Direct invocation (body: `{"input": {...}, "idempotency_key": "optional"}`)
- `POST /schedule/:workflow` - Schedule for future execution (body: `{"input": {...}, "at": "ISO8601"}`)
- `POST /publish/:event` - Event fan-out to subscribed workflows

### Run Management

- `GET /runs` - List runs (query: `?workflow=name&limit=N`)
- `GET /runs/:id` - Run status, output, or error
- `GET /runs/:id/history` - Step-by-step execution trace
- `POST /runs/:id/cancel` - Abort running run
- `POST /runs/:id/retry` - Retry from last checkpoint

### Admin Operations

- `POST /admin/pause/:workflow` - Reject new triggers
- `POST /admin/resume/:workflow` - Undo pause
- `POST /admin/drain` - Graceful shutdown (body: `{"timeout_ms": N}`)
- `GET /admin/dead-letters/:workflow` - List failed runs
- `POST /admin/dead-letters/:id/requeue` - Retry failed run

### Internal (Worker Communication)

- `GET /internal/lease/:workflow` - Long-poll for remote workflow execution
- `POST /internal/complete/:run_id` - Post worker result (body: `{"ok": {"output": ...}}` or `{"err": {"error": ...}}`)

### Monitoring

- `GET /health` - Status + registered workflow names
- `GET /metrics` - Run counts by status

## Project Navigation

### Using the Engine Without HTTP

**To embed the engine in your own application:**

1. Depend on `domain`, `engine`, and `adapter-memory` crates
2. Create a `Registry` and register your workflows
3. Wire up adapters (e.g., `MemoryStateStore`, `MemoryEventBus`)
4. Create an `Orchestrator` with your registry and adapters
5. Call orchestrator methods directly: `trigger()`, `get_run()`, `list_runs()`, etc.

**See examples:**
- `crates/server/tests/engine_test.rs` - In-process usage
- `crates/testing/src/lib.rs` - `test_client()` helper function

### Building Alternative Adapters

The HTTP layer (`api-http` + `server`) is just one way to expose the engine. You could build:

- **CLI tool** - Trigger workflows from command line
- **gRPC service** - Replace `api-http` with `tonic`-based gRPC
- **Message queue consumer** - Trigger from Kafka/RabbitMQ/SQS
- **Lambda function** - Wrap orchestrator in serverless handler
- **WebSocket server** - Real-time workflow status updates
- **Embedded in another service** - No network layer at all

The only requirement is implementing the port traits from `domain::ports` if you need custom storage/event buses.

### Adding a New Rust Workflow (HTTP Server)

1. Create file in `crates/server/src/workflows/my_workflow.rs`
2. Implement `Workflow` trait
3. Export in `crates/server/src/workflows/mod.rs`: `pub mod my_workflow;`
4. Register in `crates/server/src/main.rs`: `registry.register(MyWorkflow);`

**For in-process usage:** Skip steps 1, 3, and 4. Just implement the trait and register in your own composition root.

### Adding a New TypeScript Workflow

**For HTTP server usage:**

1. Define workflow with `defineWorkflow()` in client code
2. Add to worker's workflow array: `createWorker({ workflows: [myWorkflow] })`
3. Register as `RemoteWorkflow` in `main.rs`: `registry.register(RemoteWorkflow::new("my_workflow", remote_hub.clone()));`

**For in-process usage:** The TypeScript SDK is designed for HTTP communication. For pure Rust in-process usage, implement workflows in Rust directly.

### Modifying Domain Types

**Critical**: `domain` crate has zero I/O dependencies. Changes here must not introduce:
- Network I/O (`reqwest`, `hyper`)
- File system I/O (beyond `std::fs` in tests)
- Concrete adapter types (`MemoryStateStore`, etc.)

Only depend on traits defined in `domain/src/ports.rs`.

### Adding a New Adapter

**Storage or Event Bus Adapter:**

1. Create new crate: `crates/adapter-name/`
2. Add to workspace members in root `Cargo.toml`
3. Depend only on `domain` crate
4. Implement required traits from `domain::ports` (`StateStore`, `EventPublisher`, `EventSubscriber`, etc.)
5. Wire up in your composition root (e.g., `server/src/main.rs` for HTTP, or your own entry point)

**Alternative Protocol Adapter (replacing HTTP):**

1. Create new crate: `crates/api-grpc/` (or `api-cli`, `api-kafka`, etc.)
2. Depend on `domain` and `engine` crates (NOT `api-http`)
3. Implement your protocol layer (gRPC, CLI commands, message queue consumer, etc.)
4. Create your own composition root that wires your protocol adapter to the engine
5. `server` crate is just one example - you don't need to modify it

## Common Gotchas

### 1. TypeScript Worker Step Checkpointing

**Issue**: TS worker `ctx.step()` does NOT persist through server's `StateStore` yet.

**Impact**: Worker restart mid-run re-executes from top instead of resuming from cached steps.

**Workaround**: Ensure worker process stability, or design steps to be idempotent.

**Status**: Known limitation, not implemented yet.

### 2. Memory Adapter Durability

**Issue**: `adapter-memory` loses all state on server restart.

**Impact**: All runs, checkpoints, and history are lost when `cargo run -p server` is stopped.

**Workaround**: Use scheduled workflows and client-side retry logic for critical flows.

**Status**: `migrations/` reserved for Postgres adapter (not implemented yet).

### 3. Remote Workflow Cancellation

**Issue**: `ctx.parallel` with `FailFast` cancels Rust futures correctly, but doesn't signal TS workers to stop mid-execution.

**Impact**: Cancelled remote workflow may continue running on worker side.

**Status**: Known limitation, worker cancellation signal not implemented yet.

### 4. Exact UUID Version Pinning

**Context**: `uuid = "=1.10.0"` is pinned to exact version in workspace dependencies.

**Reason**: Avoid breaking changes in UUID generation between patch versions.

**Action**: Do not change this pin without testing all workflow ID generation.

### 5. ctx.waitForEvent Not Implemented in TS

**Issue**: Calling `ctx.waitForEvent()` in TypeScript worker handler throws error.

**Workaround**: Use event subscriptions at workflow level instead of mid-execution waiting.

**Status**: Planned feature, not implemented yet.

## Dependencies

### Rust Workspace Dependencies

All versions managed in root `Cargo.toml` `[workspace.dependencies]`:

- `tokio = "1"` (full features)
- `axum = "0.7"`
- `serde = "1"` (derive)
- `serde_json = "1"`
- `async-trait = "0.1"`
- `thiserror = "1"`
- `uuid = "=1.10.0"` (exact, v4 + serde)
- `chrono = "0.4"` (serde)
- `futures = "0.3"`
- `tracing = "0.1"`
- `tracing-subscriber = "0.3"`
- `getrandom = "=0.2.15"` (exact)

### TypeScript Dependencies

In `sdks/typescript/package.json`:

- **Runtime**: `zod ^4.4.3` (only runtime dependency)
- **Dev**: `typescript ^7.0.2`, `@types/node ^26.1.2`

## Security Considerations

**For HTTP deployments** (using `api-http` + `server`):

- **No authentication**: API endpoints are unauthenticated. Add auth middleware in `api-http` if deploying publicly.
- **No authorization**: Any client can trigger any workflow. Implement workflow-level permissions if needed.
- **No input validation beyond type safety**: Workflows receive any JSON matching input schema. Add business-level validation in workflow handlers.
- **Long-poll lease duration**: Default 30s. Workers must complete or heartbeat within this window.

**For in-process embedded usage:**

Security is application-specific - the engine itself just orchestrates workflows. Apply your application's existing security model to workflow triggers.

## Performance Notes

- **Concurrency limits**: Set via `WorkflowConfig` per workflow
- **Retry backoff**: Configurable per workflow (fixed or exponential)
- **Step checkpointing**: Rust workflows checkpoint every step; TS workers currently don't
- **Event fan-out**: All subscribed workflows triggered immediately on event publish
- **Memory usage**: `MemoryStateStore` keeps all run history in RAM until process restart

## Debugging Tips

### Enable Trace Logging

```bash
RUST_LOG=debug cargo run -p server
# or
RUST_LOG=trace cargo run -p server
```

### Inspect Run History

```bash
curl http://localhost:8080/runs/:id/history
```

Returns step-by-step execution trace with timestamps and results.

### Check Dead Letters

```bash
curl http://localhost:8080/admin/dead-letters/:workflow
```

Lists all failed runs for a workflow.

### Test with Virtual Clock

```rust
let (orchestrator, test_engine) = test_client(registry);
test_engine.advance_time(Duration::from_hours(1)); // instant
```

Proves time-dependent behavior (sleeps, timeouts) without waiting.

## Release Checklist

Before merging:

1. `cargo test --workspace` passes
2. `cargo clippy --workspace` has no warnings
3. `cargo fmt --all --check` passes
4. `cd sdks/typescript && bun test` passes
5. Integration test with running server + TS worker succeeds
6. No new dependencies added without justification
7. Public API changes documented in relevant files

## Future Work (Not Implemented Yet)

- **Postgres adapter**: Persistent `StateStore`, migrations in `migrations/`
- **TS worker step checkpointing**: Persist `ctx.step()` results server-side
- **ctx.waitForEvent**: Mid-workflow event waiting
- **Remote workflow cancellation signal**: Notify TS workers of cancelled runs
- **Authentication/authorization**: Secure API endpoints
- **Observability**: Metrics, distributed tracing
- **Horizontal scaling**: Multi-instance orchestrator with distributed locking
