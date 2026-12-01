//! # Runstone
//!
//! A durable workflow engine with checkpointed steps, retries, and
//! event-driven triggers.
//!
//! This crate is the single entry point: it re-exports the engine
//! ([`runstone_core`]) and, behind a feature flag, the HTTP adapter
//! ([`runstone_http`]).
//!
//! | Need | Dependency |
//! |---|---|
//! | embed the engine in-process | `runstone = "0.1"` |
//! | embed the HTTP router in your own server | `runstone = { version = "0.1", features = ["http"] }` |
//! | virtual-time tests | `runstone = { version = "0.1", features = ["testing"] }` |
//!
//! ## Quick start (in-process)
//!
//! ```rust,no_run
//! use runstone::{
//!     Workflow, Context, WorkflowError, Registry, Orchestrator,
//!     MemoryStateStore, MemoryEventBus, BroadcastRealtimeBus,
//! };
//! use std::sync::Arc;
//! # use serde::{Serialize, Deserialize};
//! # use futures::future::BoxFuture;
//! #
//! # #[derive(Debug, Serialize, Deserialize)]
//! # struct MyInput { user_id: String }
//! #
//! # #[derive(Debug, Serialize, Deserialize)]
//! # struct MyOutput { result: String }
//! #
//! # struct MyWorkflow;
//! #
//! # impl Workflow for MyWorkflow {
//! #     const NAME: &'static str = "my_workflow";
//! #     type Input = MyInput;
//! #     type Output = MyOutput;
//! #
//! #     fn run(&self, ctx: Context, input: Self::Input)
//! #         -> BoxFuture<'static, Result<Self::Output, WorkflowError>>
//! #     {
//! #         Box::pin(async move {
//! #             let result = ctx.step("process", || async {
//! #                 Ok(format!("processed {}", input.user_id))
//! #             }).await?;
//! #             Ok(MyOutput { result })
//! #         })
//! #     }
//! # }
//! #
//! # #[tokio::main]
//! # async fn main() {
//! let mut registry = Registry::new();
//! registry.register(MyWorkflow);
//!
//! let store = MemoryStateStore::new();
//! let bus = MemoryEventBus::new();
//! let orchestrator = Orchestrator::new(
//!     registry,
//!     store,
//!     bus.clone(),
//!     bus,
//!     Arc::new(BroadcastRealtimeBus::new()),
//! );
//!
//! let run_id = orchestrator
//!     .trigger("my_workflow", serde_json::json!({"user_id": "u123"}))
//!     .await
//!     .unwrap();
//!
//! let snapshot = orchestrator.get_run(run_id).await.unwrap();
//! # }
//! ```
//!
//! ## Quick start (HTTP router)
//!
//! ```rust,no_run
//! # #[cfg(feature = "http")]
//! # async fn run() -> std::io::Result<()> {
//! use runstone::http::{build_app, router};
//!
//! let app = router(build_app());
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
//! axum::serve(listener, app).await
//! # }
//! ```

#![forbid(unsafe_code)]

// The whole engine, re-exported unchanged: `runstone::Context` behaves
// exactly like `runstone_core::Context` (same types, same docs).
pub use runstone_core::*;

/// The HTTP/JSON adapter, enabled with `features = ["http"]`.
///
/// Contains the router, `build_app`, `serve`, configuration loading, and the
/// DTO/handler modules — identical to depending on `runstone-http` directly.
#[cfg(feature = "http")]
pub mod http {
    pub use runstone_http::*;
}
