use crate::dto::{
    parse_run_id, ApiResult, ApiWrap, ListRunsQuery, StepResultBody, WriteStepRequest,
};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use std::str::FromStr;
use std::sync::Arc;
use workflow_engine::{Orchestrator, Paginated, RunFilter, RunSnapshot, StepRecord, WorkflowError};

pub async fn get_run(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
) -> ApiResult<RunSnapshot> {
    let id = parse_run_id(&id)?;
    let snapshot = orch.get_run(id).await.map_err(ApiWrap)?;
    Ok(Json(snapshot))
}

pub async fn list_runs(
    State(orch): State<Arc<Orchestrator>>,
    Query(q): Query<ListRunsQuery>,
) -> ApiResult<Paginated<RunSnapshot>> {
    let event_id = q
        .event_id
        .as_deref()
        .map(workflow_engine::RunId::from_str)
        .transpose()
        .map_err(|_| {
            ApiWrap(WorkflowError::InvalidInput {
                workflow: "*".to_string(),
                reason: "invalid event_id format".to_string(),
            })
        })?;
    let filter = RunFilter {
        workflow: q.workflow,
        event_id,
        limit: q.limit,
        ..Default::default()
    };
    let page = orch.list_runs(filter).await.map_err(ApiWrap)?;
    Ok(Json(page))
}

pub async fn history(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
) -> ApiResult<Vec<StepRecord>> {
    let id = parse_run_id(&id)?;
    let records = orch.history(id).await.map_err(ApiWrap)?;
    Ok(Json(records))
}

pub async fn write_step(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
    Json(req): Json<WriteStepRequest>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let run_id = parse_run_id(&id)?;
    let result = match req.result {
        StepResultBody::Ok(v) => Ok(v),
        StepResultBody::Err(e) => Err(e),
    };
    orch.record_step(run_id, req.name, result)
        .await
        .map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn cancel(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let id = parse_run_id(&id)?;
    orch.cancel(id).await.map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn retry(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let id = parse_run_id(&id)?;
    orch.retry(id).await.map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}
