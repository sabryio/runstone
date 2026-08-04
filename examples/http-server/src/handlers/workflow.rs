use crate::dto::{
    ApiResult, ApiWrap, PublishRequest, PublishResponse, ScheduleRequest, TriggerRequest,
    TriggerResponse,
};
use axum::extract::{Path, State};
use axum::Json;
use std::sync::Arc;
use workflow_engine::Orchestrator;

pub async fn trigger(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
    Json(req): Json<TriggerRequest>,
) -> ApiResult<TriggerResponse> {
    let run_id = match req.idempotency_key {
        Some(key) => orch.trigger_idempotent(&key, &workflow, req.input).await,
        None => orch.trigger(&workflow, req.input).await,
    }
    .map_err(ApiWrap)?;
    Ok(Json(TriggerResponse { run_id }))
}

pub async fn schedule(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
    Json(req): Json<ScheduleRequest>,
) -> ApiResult<TriggerResponse> {
    let run_id = orch
        .schedule(&workflow, req.input, req.at)
        .await
        .map_err(ApiWrap)?;
    Ok(Json(TriggerResponse { run_id }))
}

pub async fn publish(
    State(orch): State<Arc<Orchestrator>>,
    Path(event): Path<String>,
    Json(req): Json<PublishRequest>,
) -> Result<Json<PublishResponse>, ApiWrap<workflow_engine::WorkflowError>> {
    let event_id = orch
        .publish_correlated(&event, req.correlation_id.as_deref(), req.payload)
        .await
        .map_err(ApiWrap)?;
    Ok(Json(PublishResponse { event_id }))
}
