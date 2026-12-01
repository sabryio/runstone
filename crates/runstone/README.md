# Runstone

**Runs that don't forget.**

A durable workflow engine with a Rust core. Checkpointed steps, retries with
backoff, event-driven fan-out and direct invocation on one surface, and a
worker protocol any language can implement.

This is the umbrella crate: one dependency, and the transport is a feature.

| You want | Add this |
|---|---|
| the engine, embedded in-process | `runstone = "0.1"` |
| the engine **plus** the HTTP router/server | `runstone = { version = "0.1", features = ["http"] }` |
| virtual-time tests (`test_client`, `TestEngine`) | `runstone = { version = "0.1", features = ["testing"] }` |

## Quick start

```rust
use runstone::{Context, Workflow, WorkflowError};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct MyInput { pub id: String }

#[derive(Debug, Serialize, Deserialize)]
pub struct MyOutput { pub result: String }

pub struct MyWorkflow;

impl Workflow for MyWorkflow {
    const NAME: &'static str = "my_workflow";
    type Input = MyInput;
    type Output = MyOutput;

    fn run(&self, ctx: Context, input: Self::Input)
        -> BoxFuture<'static, Result<Self::Output, WorkflowError>>
    {
        Box::pin(async move {
            let result = ctx.step("process", || async {
                Ok(format!("processed {}", input.id))
            }).await?;
            Ok(MyOutput { result })
        })
    }
}
```

Wire it to an orchestrator:

```rust
use runstone::{Registry, Orchestrator, MemoryStateStore, MemoryEventBus, BroadcastRealtimeBus};
use std::sync::Arc;

let mut registry = Registry::new();
registry.register(MyWorkflow);

let bus = MemoryEventBus::new();
let orchestrator = Orchestrator::new(
    registry,
    MemoryStateStore::new(),
    bus.clone(),
    bus,
    Arc::new(BroadcastRealtimeBus::new()),
);

let run_id = orchestrator.trigger("my_workflow", serde_json::json!({"id": "u123"})).await?;
```

With `features = ["http"]` the same types come with a server:

```rust
use runstone::http::{build_app, router, serve, Config};

let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
axum::serve(listener, router(build_app())).await
```

## What's in the box

- **Checkpointed steps** — `ctx.step` caches successes; a retry replays instead of re-running.
- **Two trigger models, one code path** — `trigger(name, input)` and `publish(event, payload)`.
- **Retries, timeouts, concurrency limits** — per workflow, via `WorkflowConfig`.
- **Scheduling and events** — `schedule(at)` and `waitForEvent` with correlation IDs.
- **Language-agnostic workers** — four HTTP endpoints: register, lease, complete, fetch.
- **Clean Architecture core** — `runstone-core` has no HTTP or I/O dependencies;
  storage (`StateStore`), clock, and realtime bus are traits.

## Crates

| Crate | Role |
|---|---|
| `runstone` | this umbrella crate |
| [`runstone-core`](https://crates.io/crates/runstone-core) | engine: domain, ports, in-memory adapters, orchestrator |
| [`runstone-http`](https://crates.io/crates/runstone-http) | HTTP/JSON adapter and `runstone-http` server binary |

## License

MIT OR Apache-2.0, at your option.
