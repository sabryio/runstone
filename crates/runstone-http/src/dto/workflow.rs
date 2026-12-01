use runstone_core::RunId;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
pub struct TriggerRequest {
    pub input: serde_json::Value,
    pub idempotency_key: Option<String>,
}

#[derive(Serialize)]
pub struct TriggerResponse {
    pub run_id: RunId,
}

#[derive(Deserialize)]
pub struct ScheduleRequest {
    pub input: serde_json::Value,
    pub at: chrono::DateTime<chrono::Utc>,
}

#[derive(Deserialize)]
pub struct PublishRequest {
    pub payload: serde_json::Value,
    pub correlation_id: Option<String>,
}

#[derive(Serialize)]
pub struct PublishResponse {
    pub event_id: RunId,
    /// Workflows successfully triggered by this event.
    pub triggered: Vec<String>,
    /// Subscribed workflows that could not be triggered, with the reason —
    /// lets clients tell "delivered to all" from "delivered to no one".
    pub failed: Vec<FailedDelivery>,
}

#[derive(Serialize)]
pub struct FailedDelivery {
    pub workflow: String,
    pub error: String,
}
