use crate::domain::types::{
    Paginated, RunFilter, RunId, RunSnapshot, RunStatus, StepRecord, WorkflowError,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};

/// ISP: read path split from write path — a component that only ever needs
/// to answer "what's the status of run X" (e.g. the HTTP GET handler) depends
/// on RunReader alone, never pulled into the write surface.
#[async_trait]
pub trait RunReader: Send + Sync {
    async fn get_run(&self, id: RunId) -> Result<RunSnapshot, WorkflowError>;
    async fn list_runs(&self, filter: RunFilter) -> Result<Paginated<RunSnapshot>, WorkflowError>;
    async fn history(&self, id: RunId) -> Result<Vec<StepRecord>, WorkflowError>;
}

/// DIP: the engine's orchestrator depends on this trait only — adapter-memory
/// and (later) adapter-postgres are the only crates that know a concrete impl.
#[async_trait]
pub trait StateStore: RunReader {
    async fn create_run(
        &self,
        id: RunId,
        workflow: &str,
        input: serde_json::Value,
        event_id: Option<RunId>,
    ) -> Result<(), WorkflowError>;

    async fn record_step(&self, record: StepRecord) -> Result<(), WorkflowError>;

    /// Returns a cached result if this step already ran for this run (replay-on-crash).
    async fn get_step_result(
        &self,
        run: RunId,
        step: &str,
    ) -> Result<Option<Result<serde_json::Value, String>>, WorkflowError>;

    async fn set_status(&self, id: RunId, status: RunStatus) -> Result<(), WorkflowError>;

    /// Idempotency support: returns the existing RunId if this key was seen before.
    async fn find_by_idempotency_key(&self, key: &str) -> Result<Option<RunId>, WorkflowError>;

    async fn put_idempotency_key(&self, key: &str, run: RunId) -> Result<(), WorkflowError>;
}

/// DIP: Context::sleep delegates to this instead of calling tokio::time
/// directly — lets a test double fast-forward virtual time (TestClock)
/// while production uses RealClock unchanged.
#[async_trait]
pub trait Clock: Send + Sync {
    async fn sleep(&self, duration: std::time::Duration);
}

/// ISP: PublishEvent is orthogonal to SubscribeEvent (the orchestrator publishes;
/// only the engine worker subscribes) — no implementer is forced into the
/// other half of what would otherwise be one fat EventBus trait.
#[async_trait]
pub trait EventPublisher: Send + Sync {
    /// Publish an event. `correlation_id` scopes delivery to waiters that
    /// requested that exact ID. `None` broadcasts to all subscribers (fan-out).
    async fn publish(
        &self,
        name: &str,
        correlation_id: Option<&str>,
        payload: serde_json::Value,
    ) -> Result<(), WorkflowError>;
}

#[async_trait]
pub trait EventSubscriber: Send + Sync {
    /// Subscribe to events named `name`. `correlation_id: Some(id)` filters
    /// the stream to only events published with that exact ID.
    /// `correlation_id: None` receives all events for that name (fan-out).
    async fn subscribe(
        &self,
        name: &str,
        correlation_id: Option<&str>,
    ) -> Result<BoxStream<'static, serde_json::Value>, WorkflowError>;
}

// DIP: Orchestrator and Context depend on this trait, not the concrete broadcast adapter
#[async_trait]
pub trait RealtimeBus: Send + Sync {
    async fn publish(
        &self,
        channel: &str,
        topic: &str,
        run_id: Option<RunId>,
        message: serde_json::Value,
    ) -> Result<(), WorkflowError>;

    async fn subscribe(
        &self,
        channel: &str,
        topics: &[&str],
        filter: Option<ChannelFilter>,
    ) -> Result<BoxStream<'static, ChannelMessage>, WorkflowError>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelMessage {
    pub channel: String,
    pub topic: String,
    pub run_id: Option<RunId>,
    pub data: serde_json::Value,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ChannelFilter {
    pub run_id: Option<RunId>,
}

/// DIP: Context needs to trigger/await other workflows (ctx.call / ctx.spawn),
/// but domain must not depend on the engine crate that implements dispatch.
/// The engine's Orchestrator implements this; Context only sees the trait.
#[async_trait]
pub trait WorkflowInvoker: Send + Sync {
    async fn call(
        &self,
        workflow: &str,
        input: serde_json::Value,
    ) -> Result<serde_json::Value, WorkflowError>;

    async fn spawn(&self, workflow: &str, input: serde_json::Value)
        -> Result<RunId, WorkflowError>;
}
