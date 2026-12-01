use crate::dto::{ApiResult, ApiWrap, DrainRequest, parse_run_id};
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use runstone_core::{AdminClient, Orchestrator, RunSnapshot, WorkflowError};
use std::sync::Arc;
use std::time::Duration;

/// Pausing an unregistered name is almost always a typo, and silently
/// accepting it means the operator believes the workflow is paused when it is
/// not. Unknown names are a 404 instead.
fn ensure_registered(orch: &Orchestrator, workflow: &str) -> Result<(), ApiWrap<WorkflowError>> {
    if orch.registered_workflows().iter().any(|n| n == workflow) {
        Ok(())
    } else {
        Err(ApiWrap(WorkflowError::UnknownWorkflow {
            name: workflow.to_string(),
        }))
    }
}

pub async fn pause_workflow(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    ensure_registered(&orch, &workflow)?;
    AdminClient::new(orch).pause_workflow(&workflow);
    Ok(StatusCode::NO_CONTENT)
}

pub async fn resume_workflow(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    ensure_registered(&orch, &workflow)?;
    AdminClient::new(orch).resume_workflow(&workflow);
    Ok(StatusCode::NO_CONTENT)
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
