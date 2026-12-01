//! # Runstone core
//!
//! A durable workflow engine with checkpointed steps, retries, and event-driven triggers.
//!
//! ## Quick Start
//!
//! ```rust,no_run
//! use runstone_core::{
//!     Workflow, Context, WorkflowError, Registry, Orchestrator,
//!     MemoryStateStore, MemoryEventBus, BroadcastRealtimeBus,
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
//! let orchestrator = Orchestrator::new(
//!     registry,
//!     store,
//!     bus.clone(),
//!     bus,
//!     Arc::new(BroadcastRealtimeBus::new()),
//! );
//!
//! // Trigger workflow
//! let run_id = orchestrator.trigger("my_workflow",
//!     serde_json::json!({"user_id": "u123"})).await.unwrap();
//!
//! // Poll for completion
//! let snapshot = orchestrator.get_run(run_id).await.unwrap();
//! # }
//! ```

// Clean Architecture layers
pub mod adapters;
pub mod application;
pub mod domain;
pub mod ports;

// Re-exports for convenience - Domain layer
pub use domain::context::Context;
pub use domain::event::Event;
pub use domain::realtime::RealtimeContext;
pub use domain::types::{
    BackoffStrategy, JoinPolicy, RetryPolicy, RunId, WorkflowConfig, WorkflowError,
};
pub use domain::types::{
    EngineMetrics, FetchRequest, FetchResponse, Paginated, RunFailedError, RunFailedPayload,
    RunFilter, RunSnapshot, RunStatus, RunStatusKind, StepRecord,
};
pub use domain::workflow::{ErasedWorkflow, Workflow};

// Re-exports - Ports layer
pub use ports::{
    ChannelFilter, ChannelMessage, Clock, EventPublisher, EventSubscriber, RealtimeBus, RunReader,
    StateStore, WorkflowInvoker,
};

// Re-exports - Adapters layer
#[cfg(any(test, feature = "testing"))]
pub use adapters::TestClock;
pub use adapters::{BroadcastRealtimeBus, MemoryEventBus, MemoryStateStore, RealClock};

// Re-exports - Application layer
pub use application::orchestrator::FanoutDelivery;
pub use application::remote::WorkflowRegistration;
#[cfg(any(test, feature = "testing"))]
pub use application::testing::{TestEngine, test_client};
pub use application::{AdminClient, Lease, Orchestrator, Registry, RemoteHub, RemoteWorkflow};
