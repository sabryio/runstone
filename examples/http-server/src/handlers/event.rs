use crate::dto::{ApiWrap, WaitEventQuery};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;
use std::sync::Arc;
use std::time::Duration;
use workflow_engine::{EventSubscriber, WorkflowError};

#[derive(Serialize)]
struct WaitEventResponse {
    payload: serde_json::Value,
}

pub async fn wait_event(
    State(bus): State<Arc<dyn EventSubscriber>>,
    Path(event_name): Path<String>,
    Query(q): Query<WaitEventQuery>,
) -> Result<Response, ApiWrap<WorkflowError>> {
    use futures::StreamExt;
    let timeout = Duration::from_millis(q.timeout_ms.unwrap_or(25_000));
    let mut stream = bus
        .subscribe(&event_name, Some(&q.correlation_id))
        .await
        .map_err(ApiWrap)?;
    match tokio::time::timeout(timeout, stream.next()).await {
        // A delivery gap (lag) is a real error — reporting 204 would make the
        // client believe "no event yet" when events were actually dropped.
        Ok(Some(Err(e))) => Err(ApiWrap(e)),
        Ok(Some(Ok(payload))) => Ok(Json(WaitEventResponse { payload }).into_response()),
        _ => Ok(StatusCode::NO_CONTENT.into_response()),
    }
}
