use crate::dto::{ApiResult, HealthResponse};
use axum::extract::State;
use axum::Json;
use std::sync::Arc;
use workflow_engine::{EngineMetrics, Orchestrator};

pub async fn health(State(orch): State<Arc<Orchestrator>>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        workflows: orch.registered_workflows(),
    })
}

pub async fn metrics(State(orch): State<Arc<Orchestrator>>) -> ApiResult<EngineMetrics> {
    use crate::dto::ApiWrap;
    Ok(Json(orch.metrics().await.map_err(ApiWrap)?))
}
