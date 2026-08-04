use crate::dto::{parse_run_id, ApiResult, ApiWrap, DrainRequest};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use std::sync::Arc;
use std::time::Duration;
use workflow_engine::{AdminClient, Orchestrator, RunSnapshot, WorkflowError};

pub async fn pause_workflow(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
) -> StatusCode {
    AdminClient::new(orch).pause_workflow(&workflow);
    StatusCode::NO_CONTENT
}

pub async fn resume_workflow(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
) -> StatusCode {
    AdminClient::new(orch).resume_workflow(&workflow);
    StatusCode::NO_CONTENT
}

pub async fn drain(
    State(orch): State<Arc<Orchestrator>>,
    Json(req): Json<DrainRequest>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    AdminClient::new(orch)
        .drain(Duration::from_millis(req.timeout_ms))
        .await
        .map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn dead_letters(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
) -> ApiResult<Vec<RunSnapshot>> {
    let items = AdminClient::new(orch)
        .dead_letters(&workflow)
        .await
        .map_err(ApiWrap)?;
    Ok(Json(items))
}

pub async fn requeue_dead_letter(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let id = parse_run_id(&id)?;
    AdminClient::new(orch)
        .requeue_dead_letter(id)
        .await
        .map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}
