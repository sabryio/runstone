use crate::error::WorkflowError;
use crate::ids::RunId;
use crate::run::{Paginated, RunFilter, RunSnapshot, RunStatus, StepRecord};
use async_trait::async_trait;
use futures::stream::BoxStream;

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

pub struct RealClock;

#[async_trait]
impl Clock for RealClock {
    async fn sleep(&self, duration: std::time::Duration) {
        tokio::time::sleep(duration).await;
    }
}

// Re-export RealtimeBus from the realtime module to keep ports as the trait collection
pub use crate::realtime::RealtimeBus;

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
