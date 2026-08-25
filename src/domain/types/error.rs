use crate::domain::types::RunId;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;

/// SRP: one exhaustive taxonomy of everything that can go wrong, each variant
/// carrying enough structured context to act on programmatically — callers
/// never need to string-match an error message.
#[derive(Debug, Clone, Error, Serialize, Deserialize)]
pub enum WorkflowError {
    #[error("step '{step}' failed on attempt {attempt}: {cause}")]
    StepFailed {
        step: String,
        cause: String,
        attempt: u32,
    },

    #[error("step '{step}' raised a non-retryable error: {cause}")]
    Fatal { step: String, cause: String },

    #[error("step '{step}' timed out after {after_secs}s")]
    Timeout { step: String, after_secs: u64 },

    #[error("run {run_id} not found")]
    NotFound { run_id: RunId },

    #[error("workflow '{name}' is not registered")]
    UnknownWorkflow { name: String },

    #[error("run {run_id} was cancelled")]
    Cancelled { run_id: RunId },

    #[error("workflow '{workflow}' concurrency limit reached")]
    ConcurrencyLimitReached { workflow: String },

    #[error("invalid input for workflow '{workflow}': {reason}")]
    InvalidInput { workflow: String, reason: String },

    #[error("run {run_id}: illegal status transition from {from} to {to}")]
    InvalidTransition {
        run_id: RunId,
        from: String,
        to: String,
    },

    #[error("internal engine error: {0}")]
    Internal(String),
}

impl WorkflowError {
    pub fn timeout(step: impl Into<String>, after: Duration) -> Self {
        Self::Timeout {
            step: step.into(),
            after_secs: after.as_secs(),
        }
    }
}
