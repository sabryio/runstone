use crate::application::remote::RemoteHub;
use crate::{Context, ErasedWorkflow, RunId, WorkflowConfig, WorkflowError};
use futures::future::BoxFuture;
use std::sync::Arc;

/// A workflow whose handler runs in a remote worker process (TypeScript, Python, etc.).
///
/// The Orchestrator dispatches to this identically to any Rust-native workflow —
/// the only difference is that `run_erased` enqueues the work via the RemoteHub
/// and awaits the result over a oneshot channel instead of executing locally.
///
/// Instances are created dynamically by `RemoteHub::register_worker` when a
/// worker connects — no manual `RemoteWorkflow::new` calls needed in Rust code.
pub struct RemoteWorkflow {
    name: String,
    config: WorkflowConfig,
    hub: Arc<RemoteHub>,
}

impl RemoteWorkflow {
    /// Creates a dynamically-named remote workflow. Used by `RemoteHub::register_worker`.
    pub fn new_dynamic(name: String, hub: Arc<RemoteHub>) -> Self {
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
    fn name(&self) -> &str {
        &self.name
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
        let name = self.name.clone();
        Box::pin(async move {
            let (tx, rx) = tokio::sync::oneshot::channel();

            let _guard = PendingGuard {
                hub: hub.clone(),
                run_id,
            };

            hub.enqueue(&name, run_id, input, tx).await?;
            let outcome = rx.await.map_err(|_| {
                WorkflowError::Internal("remote worker disconnected before completing".into())
            })?;
            outcome.map_err(|cause| WorkflowError::StepFailed {
                step: name.clone(),
                cause,
                attempt: 1,
            })
        })
    }
}

// If this future is dropped before the worker completes the run
// (engine cancel, attempt timeout), remove our pending entry —
// otherwise the completion channel leaks in the hub and this
// run id can never be completed or retried cleanly.
struct PendingGuard {
    hub: Arc<RemoteHub>,
    run_id: RunId,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.hub.abandon(self.run_id);
    }
}
