//! # Workflow Engine
//!
//! A durable workflow engine with checkpointed steps, retries, and event-driven triggers.
//!
//! ## Quick Start
//!
//! ```rust,no_run
//! use workflow_engine::{
//!     Workflow, Context, WorkflowError, Registry, Orchestrator,
//!     memory::{MemoryStateStore, MemoryEventBus},
//! };
//! use std::sync::Arc;
//! # use serde::{Serialize, Deserialize};
//! # use futures::future::BoxFuture;
//!
//! #[derive(Debug, Serialize, Deserialize)]
//! struct MyInput { user_id: String }
//!
//! #[derive(Debug, Serialize, Deserialize)]
//! struct MyOutput { result: String }
//!
//! struct MyWorkflow;
//!
//! impl Workflow for MyWorkflow {
//!     const NAME: &'static str = "my_workflow";
//!     type Input = MyInput;
//!     type Output = MyOutput;
//!
//!     fn run(&self, ctx: Context, input: Self::Input)
//!         -> BoxFuture<'static, Result<Self::Output, WorkflowError>>
//!     {
//!         Box::pin(async move {
//!             let result = ctx.step("process", || async {
//!                 Ok(format!("processed {}", input.user_id))
//!             }).await?;
//!             
//!             Ok(MyOutput { result })
//!         })
//!     }
//! }
//!
//! # #[tokio::main]
//! # async fn main() {
//! // Register workflows
//! let mut registry = Registry::new();
//! registry.register(MyWorkflow);
//!
//! // Wire up storage and event bus
//! let store = MemoryStateStore::new();
//! let bus = MemoryEventBus::new();
//! let orchestrator = Arc::new(Orchestrator::new(registry, store, bus.clone(), bus));
//!
//! // Trigger workflow
//! let run_id = orchestrator.trigger("my_workflow",
//!     serde_json::json!({"user_id": "u123"})).await.unwrap();
//!
//! // Poll for completion
//! let snapshot = orchestrator.get_run(run_id).await.unwrap();
//! # }
//! ```

// Core domain types
pub mod context;
pub mod error;
pub mod event;
pub mod ids;
pub mod invoker;
pub mod ports;
pub mod realtime;
pub mod retry;
pub mod run;
pub mod workflow;

// Engine orchestration
pub mod admin;
pub mod orchestrator;
pub mod registry;
pub mod remote;
pub mod remote_workflow;

// Built-in memory adapters
pub mod memory;

// Re-exports for convenience
pub use context::Context;
pub use error::WorkflowError;
pub use event::Event;
pub use ids::RunId;
pub use invoker::WorkflowInvoker;
pub use ports::{
    Clock, EventPublisher, EventSubscriber, RealClock, RealtimeBus, RunReader, StateStore,
};
pub use realtime::{BroadcastRealtimeBus, ChannelFilter, ChannelMessage, RealtimeContext};
pub use retry::{BackoffStrategy, JoinPolicy, RetryPolicy, WorkflowConfig};
pub use run::{
    EngineMetrics, FetchRequest, FetchResponse, Paginated, RunFailedError, RunFailedPayload,
    RunFilter, RunSnapshot, RunStatus, StepRecord,
};
pub use workflow::{ErasedWorkflow, Workflow};

// Engine components
pub use admin::AdminClient;
pub use orchestrator::Orchestrator;
pub use registry::Registry;
pub use remote::{Lease, RemoteHub, WorkflowRegistration};
pub use remote_workflow::RemoteWorkflow;
