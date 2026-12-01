# runstone-http

HTTP/JSON adapter and standalone server for [`runstone-core`](https://crates.io/crates/runstone-core).

The engine core has no transport dependencies. This crate exposes its
`Orchestrator` over HTTP so workers in any language can register, lease runs,
and post results back.

## Run the server

The binary lives in the umbrella crate, so `cargo install runstone` is the way in:

```bash
cargo install runstone
runstone
# listening on 0.0.0.0:8080
```

If you depend on this crate directly (custom adapter, different binary), the
same `serve` helper is here:

```rust
use runstone_http::{build_app, init_logging, load_config, serve};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let config = load_config()?;
init_logging(&config);
serve(build_app(), config.socket_addr()).await?;
# Ok(())
# }
```

Configuration comes from the environment:

| Variable | Default | Meaning |
|---|---|---|
| `RUNSTONE_HOST` (or `HOST`) | `0.0.0.0` | Interface to bind |
| `RUNSTONE_PORT` (or `PORT`) | `8080` | TCP port |
| `RUNSTONE_LOG_LEVEL` | `info` | Default tracing filter (`RUST_LOG` wins) |

Invalid values fail at startup instead of silently falling back to a default.

## Embed the router

```rust
use runstone_http::{build_app, router};

# async fn run() -> std::io::Result<()> {
let app = router(build_app());
let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
axum::serve(listener, app).await
# }
```

`build_app()` wires the in-memory adapters (state, events, realtime). Replace
them in `composition` for a durable deployment.

## Architecture

```text
src/bootstrap/     environment parsing, tracing setup
src/composition/   dependency graph construction (AppState)
src/dto/           HTTP request/response contracts
src/handlers/      axum handlers grouped by feature area
src/server.rs      pure router assembly + TCP serve helper
```

There is no `main.rs` here: the server binary ships with the
[`runstone`](https://crates.io/crates/runstone) umbrella crate, which depends on
this adapter. That keeps `runstone-http` a pure library and lets the umbrella own
the `cargo install` story.

## API surface

| Method | Path | Purpose |
|---|---|---|
| POST | `/trigger/:workflow` | Direct invocation |
| POST | `/schedule/:workflow` | Schedule for a future time |
| POST | `/publish/*event` | Publish an event (fan-out) |
| GET | `/runs` | List runs (`workflow`, `status`, `since`, `event_id`, `limit`) |
| GET | `/runs/:id` | Run snapshot |
| GET | `/runs/:id/history` | Step trace |
| POST | `/runs/:id/steps` | Persist a step result |
| POST | `/runs/:id/cancel` | Cancel a run |
| POST | `/runs/:id/retry` | Retry from the last checkpoint |
| GET | `/health` | Status (`503` while draining) |
| GET | `/metrics` | Run counts by status |
| GET | `/channels/:channel/subscribe` | SSE realtime stream |
| POST | `/internal/workers` | Register a worker |
| DELETE | `/internal/workers/:worker_id` | Unregister a worker |
| GET | `/internal/lease/:workflow` | Long-poll for a run |
| POST | `/internal/complete/:run_id` | Post a worker result |
| GET | `/internal/events/*event` | Long-poll for a correlated event |
| POST | `/internal/fetch/:run_id` | Checkpointed outbound HTTP (`ctx.fetch`) |
| POST | `/internal/realtime/publish` | Publish a realtime channel message |
| POST | `/admin/pause/:workflow` | Reject new triggers |
| POST | `/admin/resume/:workflow` | Undo pause |
| POST | `/admin/drain` | Graceful shutdown |
| GET | `/admin/dead-letters/:workflow` | List failed runs |
| POST | `/admin/dead-letters/:id/requeue` | Retry a failed run |

> **Security:** the API and worker endpoints are unauthenticated. Put it behind
> your own auth proxy before exposing it publicly.

## License

Licensed under either of [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT) at
your option.
