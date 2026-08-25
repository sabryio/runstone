use crate::domain::types::{RunId, WorkflowError};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// SRP: pure enum describing where a run sits in its lifecycle. No behavior.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum RunStatus {
    Pending,
    Running,
    Completed { output: serde_json::Value },
    Failed { error: String },
    Cancelled,
}

impl RunStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            RunStatus::Completed { .. } | RunStatus::Failed { .. } | RunStatus::Cancelled
        )
    }

    /// Stable snake_case label for logs and error messages.
    pub fn label(&self) -> &'static str {
        match self {
            RunStatus::Pending => "pending",
            RunStatus::Running => "running",
            RunStatus::Completed { .. } => "completed",
            RunStatus::Failed { .. } => "failed",
            RunStatus::Cancelled => "cancelled",
        }
    }
}

/// Read-model returned by StateStore/RunReader and serialized straight over HTTP —
/// this is the wire contract both the Rust and TypeScript clients agree on.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunSnapshot {
    pub id: RunId,
    pub workflow: String,
    pub status: RunStatus,
    pub input: serde_json::Value,
    /// Set only for event-triggered runs; None for direct trigger() / schedule() calls.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<RunId>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepRecord {
    pub run_id: RunId,
    pub name: String,
    pub attempt: u32,
    pub result: Result<serde_json::Value, String>,
    pub recorded_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunFilter {
    pub workflow: Option<String>,
    pub status: Option<String>,
    pub since: Option<DateTime<Utc>>,
    pub event_id: Option<RunId>,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Paginated<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineMetrics {
    pub pending: u64,
    pub running: u64,
    pub completed: u64,
    pub failed: u64,
    pub cancelled: u64,
}

pub type RunResult<T> = Result<T, WorkflowError>;

// ── System lifecycle event payloads ──────────────────────────────────────────

/// Outbound HTTP request submitted by a worker via `ctx.fetch()`.
/// The engine (Rust/reqwest) executes the request and checkpoints the response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchRequest {
    /// Step name — used as the checkpoint key for replay-on-crash.
    pub name: String,
    /// Target URL.
    pub url: String,
    /// HTTP method. Defaults to `"GET"`.
    #[serde(default = "fetch_default_method")]
    pub method: String,
    /// Request headers.
    #[serde(default)]
    pub headers: std::collections::HashMap<String, String>,
    /// Request body (UTF-8 text). `None` for GET/HEAD.
    pub body: Option<String>,
    /// Per-request timeout in milliseconds. Defaults to 30 000.
    #[serde(default = "fetch_default_timeout_ms")]
    pub timeout_ms: u64,
}

fn fetch_default_method() -> String {
    "GET".into()
}
fn fetch_default_timeout_ms() -> u64 {
    30_000
}

/// Serialized HTTP response returned to the worker and stored as a step checkpoint.
/// `.text()` and `.json()` on the TypeScript side are synchronous because the
/// body is already fully downloaded by the time the worker receives this.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchResponse {
    pub status: u16,
    /// `true` when `status` is in the 200–299 range.
    pub ok: bool,
    pub headers: std::collections::HashMap<String, String>,
    /// Response body as UTF-8 text.
    pub body: String,
}

/// whenever a run exhausts all retry attempts and transitions to Failed.
///
/// Any workflow can subscribe to this event via `on: workflowRunFailed` in the
/// TypeScript SDK — no Rust changes required. Mirrors Inngest's
/// `inngest/function.failed` pattern.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunFailedPayload {
    /// Error details from the exhausted run.
    pub error: RunFailedError,
    /// Name of the workflow that failed.
    pub workflow_id: String,
    /// ID of the specific run that failed.
    pub run_id: RunId,
    /// Original input that was passed to the failed run.
    pub input: serde_json::Value,
}

/// Error information carried inside [`RunFailedPayload`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunFailedError {
    pub message: String,
    /// Always `"WorkflowError"` for engine-level failures.
    pub name: String,
}
