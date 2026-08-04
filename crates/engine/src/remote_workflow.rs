use crate::remote::RemoteHub;
use domain::{Context, ErasedWorkflow, WorkflowConfig, WorkflowError};
use futures::future::BoxFuture;
use std::sync::Arc;

/// LSP: implements the same ErasedWorkflow contract as any Rust-native
/// workflow (via the blanket `impl<W: Workflow> ErasedWorkflow for W`) —
/// the Orchestrator dispatches to it identically, with zero special-casing.
/// The only difference is *where* the handler code actually runs.
pub struct RemoteWorkflow {
    name: &'static str,
    config: WorkflowConfig,
    hub: Arc<RemoteHub>,
}

impl RemoteWorkflow {
    pub fn new(name: &'static str, hub: Arc<RemoteHub>) -> Self {
        hub.register(name);
        Self {
            name,
            config: WorkflowConfig::default(),
            hub,
        }
    }

    pub fn with_config(mut self, config: WorkflowConfig) -> Self {
        self.config = config;
        self
    }
}

impl ErasedWorkflow for RemoteWorkflow {
    fn name(&self) -> &'static str {
        self.name
    }

    fn config(&self) -> WorkflowConfig {
        self.config.clone()
    }

    fn run_erased(
        &self,
        ctx: Context,
        input: serde_json::Value,
    ) -> BoxFuture<'static, Result<serde_json::Value, WorkflowError>> {
        let hub = self.hub.clone();
        let run_id = ctx.run_id();
        let name = self.name;
        Box::pin(async move {
            let (tx, rx) = tokio::sync::oneshot::channel();
            hub.enqueue(name, run_id, input, tx).await?;
            let outcome = rx
                .await
                .map_err(|_| WorkflowError::Internal("remote worker disconnected before completing".into()))?;
            outcome.map_err(|cause| WorkflowError::StepFailed { step: name.to_string(), cause, attempt: 1 })
        })
    }
}
