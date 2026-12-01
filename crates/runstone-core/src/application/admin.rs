use crate::application::Orchestrator;
use crate::{RunFilter, RunId, RunSnapshot, RunStatus, WorkflowError};
use std::sync::Arc;
use std::time::Duration;

/// ISP: a workflow-triggering service never needs these methods and should
/// never hold credentials for them — kept off WorkflowClient entirely.
pub struct AdminClient {
    orchestrator: Arc<Orchestrator>,
}

impl AdminClient {
    pub fn new(orchestrator: Arc<Orchestrator>) -> Self {
        Self { orchestrator }
    }

    pub fn pause_workflow(&self, name: &str) {
        self.orchestrator.paused.lock().insert(name.to_string());
    }

    pub fn resume_workflow(&self, name: &str) {
        self.orchestrator.paused.lock().remove(name);
    }

    /// Stops accepting new triggers immediately, then waits (up to `timeout`)
    /// for in-flight runs to finish naturally before returning.
    pub async fn drain(&self, timeout: Duration) -> Result<(), WorkflowError> {
        self.orchestrator
            .draining
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            // Guard is released at the end of this statement — never across
            // the `.await` below (parking_lot guards are not `Send`).
            let idle = self.orchestrator.running.lock().is_empty();
            if idle {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(WorkflowError::Internal(
                    "drain timed out with runs still in flight".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn dead_letters(&self, workflow: &str) -> Result<Vec<RunSnapshot>, WorkflowError> {
        let page = self
            .orchestrator
            .list_runs(RunFilter {
                workflow: Some(workflow.to_string()),
                ..Default::default()
            })
            .await?;
        Ok(page
            .items
            .into_iter()
            .filter(|r| matches!(r.status, RunStatus::Failed { .. }))
            .collect())
    }

    pub async fn requeue_dead_letter(&self, id: RunId) -> Result<(), WorkflowError> {
        self.orchestrator.retry(id).await
    }
}
