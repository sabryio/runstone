use serde::Deserialize;

#[derive(Deserialize)]
pub struct RealtimePublishRequest {
    pub channel: String,
    pub topic: String,
    pub run_id: String,
    pub message: serde_json::Value,
}

#[derive(Deserialize)]
pub struct SubscribeQuery {
    pub topics: String,
    pub run_id: Option<String>,
}

#[derive(Deserialize)]
pub struct WaitEventQuery {
    pub correlation_id: String,
    pub timeout_ms: Option<u64>,
}
