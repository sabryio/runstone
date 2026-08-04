use serde::Deserialize;
use workflow_engine::RunId;

#[derive(Deserialize)]
pub struct ListRunsQuery {
    pub workflow: Option<String>,
    pub event_id: Option<String>,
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
pub fn parse_run_id(raw: &str) -> Result<RunId, workflow_engine::WorkflowError> {
    use std::str::FromStr;
    RunId::from_str(raw).map_err(|_| workflow_engine::WorkflowError::InvalidInput {
        workflow: "*".to_string(),
        reason: format!("'{raw}' is not a valid run id"),
    })
}
