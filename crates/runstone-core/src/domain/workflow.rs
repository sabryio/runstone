use crate::domain::context::Context;
use crate::domain::types::{WorkflowConfig, WorkflowError};
use futures::future::BoxFuture;
use serde::Serialize;
use serde::de::DeserializeOwned;

/// SRP: defines the contract a workflow must satisfy — no execution or
/// persistence logic here, that belongs to the engine crate.
/// LSP: any Workflow impl is a drop-in substitute wherever the engine expects
/// one — the orchestrator never special-cases a specific workflow type.
pub trait Workflow: Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Serialize + DeserializeOwned + Send + Sync + 'static;
    type Output: Serialize + DeserializeOwned + Send + Sync + 'static;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>>;

    /// OCP: override to opt into non-default timeout/retry/concurrency
    /// without the engine's dispatch code changing.
    fn config(&self) -> WorkflowConfig {
        WorkflowConfig::default()
    }
}

/// Object-safe counterpart used by the registry so the engine can hold
/// `Box<dyn ErasedWorkflow>` for heterogeneous workflow types while each
/// concrete `Workflow` impl keeps its typed `Input`/`Output`. This is the
/// bridge between compile-time type safety (client side) and runtime
/// dispatch-by-name (engine side).
pub trait ErasedWorkflow: Send + Sync {
    fn name(&self) -> &str;
    fn config(&self) -> WorkflowConfig;
    fn run_erased(
        &self,
        ctx: Context,
        input: serde_json::Value,
    ) -> BoxFuture<'static, Result<serde_json::Value, WorkflowError>>;
}

impl<W: Workflow> ErasedWorkflow for W {
    fn name(&self) -> &str {
        W::NAME
    }

    fn config(&self) -> WorkflowConfig {
        Workflow::config(self)
    }

    fn run_erased(
        &self,
        ctx: Context,
        input: serde_json::Value,
    ) -> BoxFuture<'static, Result<serde_json::Value, WorkflowError>> {
        let parsed = match serde_json::from_value::<W::Input>(input) {
            Ok(v) => v,
            Err(e) => {
                return Box::pin(async move {
                    Err(WorkflowError::InvalidInput {
                        workflow: W::NAME.to_string(),
                        reason: e.to_string(),
                    })
                });
            }
        };
        let fut = self.run(ctx, parsed);
        Box::pin(async move {
            let output = fut.await?;
            serde_json::to_value(output).map_err(|e| WorkflowError::Internal(e.to_string()))
        })
    }
}
