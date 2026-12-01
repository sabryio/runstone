//! HTTP/JSON adapter for [`runstone`].
//!
//! The engine core has no transport dependencies: it exposes an
//! [`Orchestrator`](runstone_core::Orchestrator) plus trait abstractions for
//! storage, events, and realtime delivery. This crate is one concrete way to
//! expose that engine over HTTP:
//!
//! ```text
//! main.rs          entry point: config → logging → state → serve
//! bootstrap/       environment parsing and tracing setup
//! composition/     dependency graph construction (AppState)
//! dto/             HTTP request/response contracts
//! handlers/        axum handlers grouped by feature area
//! server.rs        pure router assembly + TCP serve helper
//! ```
//!
//! Everything is public so the binary is just a thin shell and downstream
//! services can embed the router into their own axum application:
//!
//! ```no_run
//! use runstone_http::{build_app, router};
//!
//! # async fn run() -> std::io::Result<()> {
//! let app = router(build_app());
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
//! axum::serve(listener, app).await
//! # }
//! ```
//!
//! The default adapters are in-memory: state does not survive a restart. Swap
//! them in [`composition`] to make the deployment durable.

#![forbid(unsafe_code)]

pub mod bootstrap;
pub mod composition;
pub mod dto;
pub mod handlers;
pub mod server;

pub use bootstrap::{Config, ConfigError, init_logging, load_config, load_config_from};
pub use composition::{AppState, build_app};
pub use server::{router, serve};
