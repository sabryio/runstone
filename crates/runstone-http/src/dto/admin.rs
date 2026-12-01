use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
pub struct DrainRequest {
    pub timeout_ms: u64,
}

#[derive(Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub workflows: Vec<String>,
}
