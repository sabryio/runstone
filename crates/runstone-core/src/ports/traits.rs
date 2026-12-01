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

    /// Appends a step checkpoint. Implementations SHOULD reject records for
    /// unknown runs (`NotFound`) and terminal runs (`InvalidTransition`) — a
    /// silently-accepted orphan checkpoint defeats the durability this log
    /// exists for.
    async fn record_step(&self, record: StepRecord) -> Result<(), WorkflowError>;

    /// Returns a cached result if this step already ran for this run (replay-on-crash).
    async fn get_step_result(
        &self,
        run: RunId,
        step: &str,
    ) -> Result<Option<Result<serde_json::Value, String>>, WorkflowError>;

    /// Writes a run status. Implementations MUST enforce the lifecycle in
    /// [`RunStatus::can_transition_to`]: an identical write is an idempotent
    /// no-op, every other illegal move (e.g. cancelling a completed run,
    /// resurrecting it as `Failed`) is rejected with
    /// `WorkflowError::InvalidTransition` so terminal results are never
    /// silently destroyed.
    async fn set_status(&self, id: RunId, status: RunStatus) -> Result<(), WorkflowError>;

    /// Moves a terminal run back to `Running` for a retry.
    ///
    /// Atomic by contract: of several concurrent callers restarting the same
    /// run, exactly one may succeed — the rest must observe
    /// `InvalidTransition` (never a second concurrent execution of one run).
    ///
    /// The default implementation is a read-then-write and is only safe for a
    /// single-writer store; adapters with transactional storage SHOULD
    /// override it with one conditional update
    /// (`UPDATE runs SET status='running' WHERE id=$1 AND status IN ('completed','failed','cancelled')`).
    async fn restart(&self, id: RunId) -> Result<(), WorkflowError> {
        let run = self.get_run(id).await?;
        if !run.status.is_terminal() {
            return Err(WorkflowError::InvalidTransition {
                run_id: id,
                from: run.status.label().to_string(),
                to: RunStatus::Running.label().to_string(),
            });
        }
        self.set_status(id, RunStatus::Running).await
    }

    /// Atomically claims a run for execution: `Pending`/`Running` become
    /// `Running` and `true` is returned; a terminal run returns `false`.
    ///
    /// This is the gate between "the run row exists" and "a handler will run".
    /// Without it, a cancel that lands between `create_run` and the executor's
    /// first write could be silently undone (`Cancelled → Running` is a legal
    /// retry transition), resurrecting a cancelled run.
    ///
    /// The default implementation is read-then-write; adapters with
    /// transactional storage SHOULD override it with one conditional update
    /// (`UPDATE runs SET status='running' WHERE id=$1 AND status IN ('pending','running')`).
    async fn begin_execution(&self, id: RunId) -> Result<bool, WorkflowError> {
        let run = self.get_run(id).await?;
        match run.status {
            RunStatus::Pending | RunStatus::Running => {
                self.set_status(id, RunStatus::Running).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Idempotency support: returns the existing RunId if this key was seen before.
    async fn find_by_idempotency_key(&self, key: &str) -> Result<Option<RunId>, WorkflowError>;

    async fn put_idempotency_key(&self, key: &str, run: RunId) -> Result<(), WorkflowError>;

    /// Atomic insert-or-get for idempotent triggering. Returns `Ok(None)` when
    /// `run` won the key (first caller), or `Ok(Some(existing))` when another
    /// run already holds it — callers must treat that run as the canonical one
    /// for the key. This is what makes concurrent `trigger_idempotent` calls
    /// race-free; `find_by_idempotency_key` + `put_idempotency_key` is NOT
    /// (check-then-act across two awaits lets both callers through).
    async fn put_idempotency_key_if_absent(
        &self,
        key: &str,
        run: RunId,
    ) -> Result<Option<RunId>, WorkflowError>;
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
    ///
    /// The stream yields `Err` when delivery was interrupted (e.g. a slow
    /// consumer lagged behind and missed events) — implementers must surface
    /// that instead of silently resuming, or waiters can hang forever waiting
    /// for an event that was dropped.
    async fn subscribe(
        &self,
        name: &str,
        correlation_id: Option<&str>,
    ) -> Result<BoxStream<'static, Result<serde_json::Value, WorkflowError>>, WorkflowError>;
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
