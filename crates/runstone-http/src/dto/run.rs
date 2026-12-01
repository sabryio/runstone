use runstone_core::RunId;
use serde::Deserialize;

#[derive(Deserialize)]
pub struct ListRunsQuery {
    pub workflow: Option<String>,
    /// Free text here on purpose: parsed to [`runstone_core::RunStatusKind`]
    /// in the handler so an unknown label produces the uniform API error
    /// instead of axum's generic query rejection.
    pub status: Option<String>,
    pub event_id: Option<String>,
    /// RFC 3339 timestamp; runs created at or after this instant.
    pub since: Option<chrono::DateTime<chrono::Utc>>,
    pub limit: Option<u32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepResultBody {
    Ok(serde_json::Value),
    Err(String),
}

#[derive(Deserialize)]
pub struct WriteStepRequest {
    pub name: String,
    pub result: StepResultBody,
}

/// Helper to parse RunId from string path parameter
pub fn parse_run_id(raw: &str) -> Result<RunId, runstone_core::WorkflowError> {
    use std::str::FromStr;
    RunId::from_str(raw).map_err(|_| runstone_core::WorkflowError::InvalidInput {
        workflow: "*".to_string(),
        reason: format!("'{raw}' is not a valid run id"),
    })
}
