use crate::error::WorkflowError;
use crate::ids::RunId;
use async_trait::async_trait;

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

    async fn spawn(
        &self,
        workflow: &str,
        input: serde_json::Value,
    ) -> Result<RunId, WorkflowError>;
}
