use serde::{Deserialize, Serialize};
use workflow_engine::RunId;

#[derive(Deserialize)]
pub struct WorkflowEntry {
    pub name: String,
    pub concurrency_limit: Option<u32>,
}

#[derive(Deserialize)]
pub struct SubscriptionEntry {
    pub event: String,
    pub workflow: String,
}

#[derive(Deserialize)]
pub struct RegisterWorkerRequest {
    pub worker_id: String,
    pub workflows: Vec<WorkflowEntry>,
    #[serde(default)]
    pub subscriptions: Vec<SubscriptionEntry>,
}

#[derive(Serialize)]
pub struct RegisterWorkerResponse {
    pub registered: Vec<String>,
}

#[derive(Serialize)]
pub struct LeaseResponse {
    pub run_id: RunId,
    pub input: serde_json::Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompleteRequest {
    Ok { output: serde_json::Value },
    Err { error: String },
}
