use crate::dto::{ApiWrap, RealtimePublishRequest, SubscribeQuery, parse_run_id};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures::stream::{Stream, StreamExt};
use runstone_core::{ChannelFilter, RealtimeBus, WorkflowError};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

pub async fn realtime_publish(
    State(realtime_bus): State<Arc<dyn RealtimeBus>>,
    axum::Json(req): axum::Json<RealtimePublishRequest>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let run_id = parse_run_id(&req.run_id)?;
    realtime_bus
        .publish(&req.channel, &req.topic, Some(run_id), req.message)
        .await
        .map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn subscribe_channel(
    State(realtime_bus): State<Arc<dyn RealtimeBus>>,
    Path(channel): Path<String>,
    Query(params): Query<SubscribeQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiWrap<WorkflowError>> {
    let topics: Vec<&str> = params
        .topics
        .split(',')
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();
    if topics.is_empty() {
        return Err(ApiWrap(WorkflowError::InvalidInput {
            workflow: "*".to_string(),
            reason: "at least one topic is required (topics=a,b)".to_string(),
        }));
    }

    let filter = params
        .run_id
        .as_deref()
        .map(|id| {
            parse_run_id(id).map(|run_id| ChannelFilter {
                run_id: Some(run_id),
            })
        })
        .transpose()?;

    let stream = realtime_bus
        .subscribe(&channel, &topics, filter)
        .await
        .map_err(ApiWrap)?;

    let sse_stream = stream.map(|msg| {
        let json = serde_json::to_string(&msg).unwrap_or_else(|_| "{}".to_string());
        Ok(Event::default().data(json))
    });

    Ok(Sse::new(sse_stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}
