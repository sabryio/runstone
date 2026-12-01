use crate::dto::{ApiResult, ApiWrap, HealthResponse};
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use runstone_core::{EngineMetrics, Orchestrator};
use std::sync::Arc;

/// Liveness + readiness. Reports `503 draining` once the engine stopped
/// admitting runs, so a load balancer takes the instance out of rotation
/// instead of forwarding work that can only fail.
pub async fn health(State(orch): State<Arc<Orchestrator>>) -> (StatusCode, Json<HealthResponse>) {
    let (status, code) = if orch.is_draining() {
        ("draining", StatusCode::SERVICE_UNAVAILABLE)
    } else {
        ("ok", StatusCode::OK)
    };
    (
        code,
        Json(HealthResponse {
            status,
            workflows: orch.registered_workflows(),
        }),
    )
}

pub async fn metrics(State(orch): State<Arc<Orchestrator>>) -> ApiResult<EngineMetrics> {
    Ok(Json(orch.metrics().await.map_err(ApiWrap)?))
}
